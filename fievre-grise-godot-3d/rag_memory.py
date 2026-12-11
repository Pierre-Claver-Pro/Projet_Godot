"""Mémoire à long terme des habitants (RAG).

Chaque souvenir est stocké sans limite, par habitant. Quand un habitant réfléchit,
on ne lui injecte pas tout : on récupère les K souvenirs les plus utiles à sa
situation du moment, puis ils sont ajoutés au prompt.

Deux modes de récupération :
  - "embeddings" : chaque souvenir devient un vecteur (modèle d'embedding Ollama,
    par exemple nomic-embed-text) ; on compare par similarité cosinus.
  - "bm25" : recherche par mots-clés, sans aucun modèle (zéro mémoire en plus).
    C'est aussi le repli automatique si le modèle d'embedding est indisponible.

Score final d'un souvenir = pertinence (0 à 1) + bonus de fraîcheur + bonus d'importance.
"""
import asyncio
import math
import re
import unicodedata
from collections import Counter

import httpx

STOP = {
    "les", "des", "une", "est", "que", "qui", "pas", "dans", "pour", "sur", "avec",
    "tu", "il", "elle", "nous", "vous", "ils", "mon", "ton", "son", "mes", "tes",
    "ses", "aux", "par", "plus", "mais", "car", "comme", "cette", "ces", "ont",
    "été", "etre", "avoir", "fait", "sont", "tout", "tous", "très", "bien",
}
STOP_NORM = set()


def _norm(text: str) -> str:
    t = unicodedata.normalize("NFD", text.lower())
    return "".join(c for c in t if unicodedata.category(c) != "Mn")


STOP_NORM = {_norm(w) for w in STOP}


def tokens(text: str) -> list:
    return [w for w in re.findall(r"[a-z0-9]+", _norm(text))
            if len(w) > 2 and w not in STOP_NORM]


class RagMemory:
    def __init__(self, ollama: str, model: str, mode: str = "embeddings"):
        self.ollama = ollama
        self.model = model
        self.mode = mode                       # "embeddings" ou "bm25"
        self.items = {}                        # id habitant -> liste de souvenirs
        self.pending = []                      # souvenirs en attente d'embedding
        self.lock = asyncio.Lock()
        self.stats = {"souvenirs": 0, "recherches": 0, "appels_embed": 0, "reperages_bm25": 0}

    # ── écriture (synchrone : l'embedding est fait plus tard, par lot)
    def add(self, agent_id: int, text: str, day: int, tick: int, importance: float = 0.5) -> None:
        item = {"text": text, "day": day, "tick": tick, "imp": importance,
                "toks": tokens(text), "vec": None}
        self.items.setdefault(agent_id, []).append(item)
        self.stats["souvenirs"] += 1
        if self.mode == "embeddings":
            self.pending.append(item)

    # ── embeddings
    async def _embed(self, client: httpx.AsyncClient, texts: list, doc: bool):
        prefix = ""
        if "nomic" in self.model:              # nomic-embed-text attend ces préfixes
            prefix = "search_document: " if doc else "search_query: "
        try:
            r = await client.post(
                f"{self.ollama}/api/embed",
                json={"model": self.model, "input": [prefix + t for t in texts],
                      "keep_alive": "30m"},
                timeout=120)
            r.raise_for_status()
            vecs = r.json()["embeddings"]
            out = []
            for v in vecs:
                n = math.sqrt(sum(x * x for x in v)) or 1.0
                out.append([x / n for x in v])
            self.stats["appels_embed"] += 1
            return out
        except Exception as e:
            print(f"[RAG] embeddings indisponibles ({type(e).__name__}) -> bascule sur BM25", flush=True)
            self.mode = "bm25"
            return None

    async def flush(self, client: httpx.AsyncClient) -> None:
        """Transforme en vecteurs tous les souvenirs en attente (un seul appel groupé)."""
        if self.mode != "embeddings":
            return
        async with self.lock:
            batch = [it for it in self.pending if it["vec"] is None]
            self.pending = []
            if not batch:
                return
            vecs = await self._embed(client, [it["text"] for it in batch], doc=True)
            if vecs is None:
                return
            for it, v in zip(batch, vecs):
                it["vec"] = v

    # ── lecture
    @staticmethod
    def _bm25(items: list, query: str) -> list:
        q = tokens(query)
        n = len(items)
        if not q or n == 0:
            return [0.0] * n
        df = Counter()
        for it in items:
            df.update(set(it["toks"]))
        avgdl = sum(len(it["toks"]) for it in items) / n or 1.0
        k1, b = 1.5, 0.75
        raw = []
        for it in items:
            tf = Counter(it["toks"])
            dl = len(it["toks"])
            s = 0.0
            for w in q:
                if w not in tf:
                    continue
                idf = math.log(1 + (n - df[w] + 0.5) / (df[w] + 0.5))
                s += idf * tf[w] * (k1 + 1) / (tf[w] + k1 * (1 - b + b * dl / avgdl))
            raw.append(s)
        m = max(raw)
        return [x / m for x in raw] if m > 0 else raw

    async def search(self, client: httpx.AsyncClient, agent_id: int, query: str,
                     k: int, now_tick: int, exclude=()) -> list:
        """Renvoie jusqu'à k tuples (score, pertinence, souvenir), meilleurs en premier."""
        items = [it for it in self.items.get(agent_id, []) if it["text"] not in exclude]
        if not items:
            return []
        self.stats["recherches"] += 1
        sims = None
        if self.mode == "embeddings":
            await self.flush(client)
            if self.mode == "embeddings":
                qv = await self._embed(client, [query], doc=False)
                if qv:
                    sims = [sum(a * b for a, b in zip(qv[0], it["vec"])) if it["vec"] else 0.0
                            for it in items]
        if sims is None:
            sims = self._bm25(items, query)
            self.stats["reperages_bm25"] += 1
        scored = []
        for it, s in zip(items, sims):
            age = max(0, now_tick - it["tick"])
            score = s + 0.15 * (0.9 ** age) + 0.1 * it["imp"]
            scored.append((score, s, it))
        scored.sort(key=lambda x: x[0], reverse=True)
        return scored[:k]