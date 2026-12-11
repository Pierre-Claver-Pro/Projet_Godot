"""RAG hybride à deux couches pour Fièvre Grise (Corvale) :
1) Base documentaire fictive datée (data/corpus_corvale.json) avec garde-fou temporel strict (C6)
2) Mémoire épisodique individuelle par agent (data/rag_memory.json) avec isolation par run_id (A1)
"""
import json
import math
import re
import unicodedata
from pathlib import Path

STOPWORDS_FR = {
    "le", "la", "les", "un", "une", "des", "de", "du", "d", "l", "et", "ou", "a", "au", "aux",
    "en", "dans", "sur", "par", "pour", "avec", "sans", "ce", "cet", "cette", "ces", "se", "sa",
    "son", "ses", "mon", "ma", "mes", "ton", "ta", "tes", "il", "elle", "ils", "elles", "on",
    "nous", "vous", "je", "tu", "qui", "que", "quoi", "dont", "est", "sont", "etait", "ete",
    "etre", "avoir", "pas", "plus", "ne", "ni", "mais", "si", "car", "comme", "tout", "tous",
    "fait", "dit", "ont", "leur", "leurs", "chez", "tres", "bien", "peu", "y", "ci",
}


def _normalize(text: str) -> str:
    return "".join(
        c for c in unicodedata.normalize("NFD", str(text).lower())
        if unicodedata.category(c) != "Mn"
    )


def _tokenize(text: str) -> list[str]:
    tokens = re.findall(r"[a-z0-9]{2,}", _normalize(text))
    return [t for t in tokens if t not in STOPWORDS_FR]


def _resolve_data_dir() -> Path:
    candidates = [
        Path("/app/data"),
        Path(__file__).resolve().parent.parent / "data",
        Path.cwd() / "data",
    ]
    for p in candidates:
        if p.exists():
            return p
    d = candidates[1]
    d.mkdir(parents=True, exist_ok=True)
    return d


class RagMemory:
    """Moteur RAG BM25 à deux couches (Corpus documentaire de Corvale + Mémoire épisodique)."""

    def __init__(
        self,
        ollama_url: str = "",
        embed_model: str = "bm25-local",
        mode: str = "bm25",
        run_id: str = "default",
    ):
        self.mode = mode
        self.embed_model = embed_model
        self.run_id = run_id
        self.data_dir = _resolve_data_dir()
        self.corpus_path = self.data_dir / "corpus_corvale.json"
        self.memory_path = self.data_dir / "rag_memory.json"

        self.corpus: list[dict] = []
        self.episodes: dict[int, list[dict]] = {}
        self.stats = {
            "tokens_embed": 0,
            "corpus_docs": 0,
            "searches": 0,
            "corpus_hits": 0,
            "episode_hits": 0,
            "future_docs_blocked": 0,
            "temporal_violations": 0,
        }
        self._load_corpus()

    def _load_corpus(self) -> None:
        if not self.corpus_path.exists():
            print(f"[RAG] Corpus introuvable : {self.corpus_path} (mémoire épisodique seule)", flush=True)
            return
        try:
            raw = json.loads(self.corpus_path.read_text(encoding="utf-8"))
            for doc in raw:
                full_text = f"{doc.get('title', '')}. {doc.get('content', '')}".strip()
                toks = _tokenize(full_text)
                self.corpus.append({
                    "doc_id": doc.get("doc_id", "DOC"),
                    "source_type": doc.get("source_type", "document"),
                    "title": doc.get("title", ""),
                    "content": doc.get("content", ""),
                    "text": f"[{doc.get('source_type', 'doc')} · J{doc.get('published_day', 0)}] {doc.get('title', '')} : {doc.get('content', '')}",
                    "published_day": int(doc.get("published_day", 0)),
                    "published_hour": float(doc.get("published_hour", 6.0)),
                    "district_affinity": doc.get("district_affinity", "all"),
                    "narrative_bias": doc.get("narrative_bias", "neutre"),
                    "reliability": doc.get("reliability", "local"),
                    "tokens": toks,
                    "layer": "corpus",
                })
            self.stats["corpus_docs"] = len(self.corpus)
            print(f"[RAG] Corpus Corvale chargé : {len(self.corpus)} documents ({self.corpus_path.name})", flush=True)
        except Exception as e:
            print(f"[RAG] Erreur chargement corpus : {type(e).__name__} {e}", flush=True)

    def add(self, agent_id: int, text: str, day: int, half_day: int, importance: float = 0.5) -> None:
        items = self.episodes.setdefault(int(agent_id), [])
        ep_id = f"EP-A{int(agent_id):02d}-{len(items) + 1:03d}"
        items.append({
            "doc_id": ep_id,
            "source_type": "memoire_agent",
            "title": f"Souvenir J{day}",
            "text": text,
            "day": int(day),
            "half_day": int(half_day),
            "importance": float(importance),
            "tokens": _tokenize(text),
            "layer": "episodique",
        })
        if len(items) > 120:
            del items[:-120]
        self._save_episodes_throttled()

    def _save_episodes_throttled(self) -> None:
        total = sum(len(v) for v in self.episodes.values())
        if total % 15 != 0:
            return
        try:
            payload = {
                "run_id": self.run_id,
                "mode": self.mode,
                "corpus_docs": self.stats["corpus_docs"],
                "agents": {
                    str(aid): [
                        {k: v for k, v in it.items() if k != "tokens"}
                        for it in items[-40:]
                    ]
                    for aid, items in self.episodes.items()
                },
            }
            self.memory_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

    def _bm25_scores(self, query_tokens: list[str], docs: list[dict], k1: float = 1.4, b: float = 0.75) -> list[float]:
        if not docs or not query_tokens:
            return [0.0] * len(docs)
        n = len(docs)
        avgdl = sum(len(d["tokens"]) for d in docs) / n or 1.0
        df = {qt: sum(1 for d in docs if qt in d["tokens"]) for qt in set(query_tokens)}

        scores = []
        for d in docs:
            toks = d["tokens"]
            dl = len(toks) or 1
            tf_map = {}
            for t in toks:
                tf_map[t] = tf_map.get(t, 0) + 1
            sc = 0.0
            for qt in query_tokens:
                tf = tf_map.get(qt, 0)
                if tf == 0:
                    continue
                idf = math.log(1.0 + (n - df.get(qt, 0) + 0.5) / (df.get(qt, 0) + 0.5))
                sc += idf * (tf * (k1 + 1.0)) / (tf + k1 * (1.0 - b + b * dl / avgdl))
            scores.append(sc)
        return scores

    def _affinity_boost(self, doc: dict, district: str, role: str, place: str) -> float:
        boost = 1.0
        aff = doc.get("district_affinity", "all")
        stype = doc.get("source_type", "")

        if aff == "all":
            boost *= 1.0
        elif aff in (district, place):
            boost *= 1.35
        else:
            boost *= 0.85

        if role == "soignante" and stype in ("bulletin_dispensaire", "fiche_hygiene"):
            boost *= 1.45
        elif role == "commerçant" and stype == "deliberation_conseil":
            boost *= 1.35
        elif role == "parent" and (aff == "ecole" or stype == "fiche_hygiene"):
            boost *= 1.30
        elif role == "aîné" and stype == "archive_epidemie":
            boost *= 1.40
        elif district == "sud" and stype in ("rumeur_quartier", "archive_epidemie"):
            boost *= 1.25
        elif district == "nord" and stype == "bulletin_dispensaire":
            boost *= 1.20

        return boost

    async def search(
        self,
        client,
        agent_id: int,
        query: str,
        k: int = 4,
        cur_half_day: int = 0,
        exclude: list[str] | None = None,
        cur_day: int = 1,
        cur_hour: float = 12.0,
        district: str = "all",
        role: str = "",
        place: str = "",
    ) -> list[tuple[float, float, dict]]:
        self.stats["searches"] += 1
        q_tokens = _tokenize(query)
        excl = set(exclude or [])

        allowed_docs = []
        blocked = 0
        for d in self.corpus:
            if (d["published_day"], d["published_hour"]) <= (int(cur_day), float(cur_hour)):
                allowed_docs.append(d)
            else:
                blocked += 1
        self.stats["future_docs_blocked"] += blocked

        corpus_scored = []
        raw_c = self._bm25_scores(q_tokens, allowed_docs)
        max_c = max(raw_c) if raw_c else 0.0
        for d, sc in zip(allowed_docs, raw_c):
            norm_sim = (sc / max_c) if max_c > 0 else 0.0
            recency_doc = 1.0 / (1.0 + 0.25 * max(0, int(cur_day) - d["published_day"]))
            aff = self._affinity_boost(d, district, role, place)
            final = (0.72 * norm_sim + 0.28 * recency_doc) * aff
            if norm_sim > 0.05 or aff >= 1.30:
                corpus_scored.append((final, round(norm_sim, 3), d))
        corpus_scored.sort(key=lambda x: x[0], reverse=True)

        ep_pool = [it for it in self.episodes.get(int(agent_id), []) if it["text"] not in excl]
        ep_scored = []
        raw_e = self._bm25_scores(q_tokens, ep_pool)
        max_e = max(raw_e) if raw_e else 0.0
        for it, sc in zip(ep_pool, raw_e):
            norm_sim = (sc / max_e) if max_e > 0 else 0.0
            age = max(0, int(cur_half_day) - it["half_day"])
            recency = 0.92 ** age
            final = 0.55 * norm_sim + 0.25 * recency + 0.20 * it["importance"]
            ep_scored.append((final, round(norm_sim, 3), it))
        ep_scored.sort(key=lambda x: x[0], reverse=True)

        k_corpus = max(1, k // 2)
        k_ep = max(1, k - k_corpus)
        chosen = corpus_scored[:k_corpus] + ep_scored[:k_ep]
        if len(chosen) < k:
            rest = corpus_scored[k_corpus:] + ep_scored[k_ep:]
            rest.sort(key=lambda x: x[0], reverse=True)
            chosen.extend(rest[: k - len(chosen)])

        for _, _, it in chosen:
            if it.get("layer") == "corpus":
                self.stats["corpus_hits"] += 1
                if (it["published_day"], it["published_hour"]) > (int(cur_day), float(cur_hour)):
                    self.stats["temporal_violations"] += 1
            else:
                self.stats["episode_hits"] += 1

        chosen.sort(key=lambda x: x[0], reverse=True)
        return chosen[:k]