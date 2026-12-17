"""Moteur Fièvre grise, version TEMPS RÉEL (v4.4 · Corvale Nord/Sud · Commerçants · Récit commun · Kafka).
Lancer :  python -m uvicorn engine:app --port 8000
Godot se connecte à ws://127.0.0.1:8000/ws
"""
import asyncio
import json
import math
import os
import random
import re
import time
import unicodedata
from collections import Counter
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect

from event_schema import SCHEMA_VERSION, build_dlq_record, validate_event
from history_store import HistoryStore
from kafka_to_sqlite import KafkaSQLiteSink
from rag_memory import RagMemory

try:
    from aiokafka import AIOKafkaProducer
except ImportError:
    AIOKafkaProducer = None


# ───────────── CONFIG ─────────────
def _env(name, default):
    v = os.getenv(name, "")
    return v if v.strip() != "" else default


N_AGENTS = int(_env("N_AGENTS", "12"))
SEED = int(_env("SEED", "42"))
BASELINE_NO_LLM = _env("BASELINE_NO_LLM", "0") == "1"
MERCHANT_AID_INIT = _env("MERCHANT_AID", "0") == "1"
EXEC_MODE = _env("EXEC_MODE", "async").strip().lower()
if EXEC_MODE not in ("sync", "async"):
    EXEC_MODE = "async"
SYNC_EVERY_SIM_SEC = float(_env("SYNC_EVERY_SIM_SEC", "45"))
SYNC_TIMEOUT_SEC = float(_env("SYNC_TIMEOUT_SEC", "60"))
RUN_TAG = _env("RUN_TAG", "")

# ── Fournisseurs API compatibles OpenAI (Gemini + Groq)
PROVIDERS = {
    "gemini": {
        "url": _env("GEMINI_BASE_URL", "https://generativelanguage.googleapis.com/v1beta/openai").rstrip("/"),
        "key": _env("GEMINI_API_KEY", ""),
    },
    "groq": {
        "url": _env("GROQ_BASE_URL", "https://api.groq.com/openai/v1").rstrip("/"),
        "key": _env("GROQ_API_KEY", ""),
    },
}

BRAINS = {
    "gemini": {
        "provider": _env("BRAIN_GEMINI_PROVIDER", "gemini"),
        "model": _env("MODEL_GEMINI", "gemini-flash-lite-latest"),
        "max_tokens": 700,
        "reasoning_effort": "",
    },
    "groq": {
        "provider": _env("BRAIN_GROQ_PROVIDER", "groq"),
        "model": _env("MODEL_GROQ", "openai/gpt-oss-20b"),
        "max_tokens": 700,
        "reasoning_effort": "low",
    },
    "reasoning": {
        "provider": _env("BRAIN_REASONING_PROVIDER", "groq"),
        "model": _env("MODEL_REASONING", "openai/gpt-oss-120b"),
        "max_tokens": 1200,
        "reasoning_effort": "low",
    },
}

BRAIN_BY_ROLE = {
    "commerçant": "gemini",
    "soignante": "gemini",
    "charismatique": "gemini",
    "ouvrier": "groq",
    "parent": "groq",
    "aîné": "groq",
}
BRAIN_BY_ID = {7: "reasoning"} if _env("USE_REASONING", "1") == "1" else {}
BRAIN_ALL = _env("BRAIN_ALL", "")
if BRAIN_ALL in BRAINS:
    BRAIN_BY_ROLE = {r: BRAIN_ALL for r in BRAIN_BY_ROLE}
    BRAIN_BY_ID = {}

# ── Apache Kafka
KAFKA_ON = _env("KAFKA_ON", "1") == "1"
KAFKA_BOOTSTRAP = _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_PREFIX = _env("KAFKA_TOPIC_PREFIX", "fievre")
KAFKA_METRICS_EVERY = int(_env("KAFKA_METRICS_EVERY", "5"))

TOPICS = {
    "epidemio": f"{KAFKA_PREFIX}.epidemiologie",
    "deplacements": f"{KAFKA_PREFIX}.deplacements",
    "dialogues": f"{KAFKA_PREFIX}.dialogues",
    "llm": f"{KAFKA_PREFIX}.llm",
    "metriques": f"{KAFKA_PREFIX}.metriques",
    "dlq": f"{KAFKA_PREFIX}.dlq",
}

# ── temps réel
TICK_SEC = float(_env("TICK_SEC", "1.0"))
DAY_SEC = float(_env("DAY_SEC", "180"))
STAY_MIN = float(_env("STAY_MIN", "12"))
STAY_MAX = float(_env("STAY_MAX", "30"))
CHAT_EVERY_SEC = float(_env("CHAT_EVERY_SEC", "8"))

# ── réflexion LLM (calibré pour éviter les 429/503 sur Free Tier)
PARALLEL = int(_env("PARALLEL", "1"))
MAX_THINK = int(_env("MAX_THINK", "2"))
THINK_MIN_SEC = float(_env("THINK_MIN_SEC", "30"))
THINK_EVERY_SEC = float(_env("THINK_EVERY_SEC", "90"))

# ── maladie (taux par JOUR simulé)
CONTAGION = float(_env("CONTAGION", "0.5"))
HOME_FACTOR = float(_env("HOME_FACTOR", "0.5"))
CHILD_VULNERABILITY = float(_env("CHILD_VULNERABILITY", "1.35"))
INCUBATION_DAYS = float(_env("INCUBATION_DAYS", "0.55"))
RECOVERY_DAYS = float(_env("RECOVERY_DAYS", "3"))
DEATH_RATE = float(_env("DEATH_RATE", "0.04"))
MIN_HOUSES = 12

# ── confiance initiale par quartier (Nord proche dispensaire vs Sud/Quartier Bas proche puits)
TRUST_BY_DISTRICT = {
    "nord": 0.75,
    "sud": 0.30,
}

# ── mémoire RAG (BM25 local par défaut)
RAG_ON = _env("RAG_ON", "1") == "1"
RAG_MODE = _env("RAG_MODE", "bm25")
EMBED_MODEL = _env("EMBED_MODEL", "nomic-embed-text")
RAG_K = int(_env("RAG_K", "4"))

_PROVIDER_COOLDOWN: dict[str, float] = {}
PROVIDER_FALLBACK_MODELS = {
    "gemini": ["gemini-flash-lite-latest", "gemini-3-flash-preview", "gemma-4-26b-a4b-it"],
    "groq": ["llama-3.1-8b-instant", "llama-3.3-70b-versatile"],
}
# ────────────────────────────────────


class KafkaEventBus:
    """Producteur Kafka asynchrone non-bloquant pour enregistrer les événements de simulation."""

    def __init__(self):
        self.enabled = KAFKA_ON and (AIOKafkaProducer is not None)
        self.connected = False
        self.producer = None
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=5000)
        self.worker_task = None
        self.stats = {
            "enabled": self.enabled,
            "connected": False,
            "sent": 0,
            "dropped": 0,
            "errors": 0,
            "dlq": 0,
            "schema_violations": 0,
            "by_topic": {t: 0 for t in TOPICS.values()},
        }

    async def start(self) -> None:
        if not KAFKA_ON:
            print("[KAFKA] Désactivé (KAFKA_ON=0)", flush=True)
            return
        if AIOKafkaProducer is None:
            print("[KAFKA] Bibliothèque aiokafka absente -> journalisation Kafka ignorée", flush=True)
            return
        for attempt in range(1, 16):
            try:
                prod = AIOKafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    acks="all",
                    compression_type="gzip",
                    linger_ms=25,
                )
                await prod.start()
                self.producer = prod
                self.connected = True
                self.stats["connected"] = True
                self.worker_task = asyncio.create_task(self._worker())
                print(f"[KAFKA] Connecté au broker {KAFKA_BOOTSTRAP}", flush=True)
                return
            except Exception as e:
                print(f"[KAFKA] Attente broker ({attempt}/15) : {type(e).__name__}", flush=True)
                await asyncio.sleep(2.0)
        print(f"[KAFKA] Broker {KAFKA_BOOTSTRAP} inaccessible -> la simulation continue sans Kafka", flush=True)

    async def stop(self) -> None:
        if self.worker_task:
            self.worker_task.cancel()
            try:
                await self.worker_task
            except asyncio.CancelledError:
                pass
        if self.producer:
            try:
                await self.producer.flush()
                await self.producer.stop()
            except Exception:
                pass
        self.connected = False
        self.stats["connected"] = False

    def emit_dlq(
        self,
        reason: str,
        source_topic: str,
        errors: list[str],
        raw_event,
        sim=None,
        agent_id: int | None = None,
        sim_time: float | None = None,
    ) -> dict:
        """Isole un événement invalide ou une erreur LLM dans la Dead Letter Queue (fievre.dlq, F4/A4)."""
        self.stats["dlq"] += 1
        rec = build_dlq_record(
            reason=reason,
            source_topic=source_topic,
            errors=errors,
            raw_event=raw_event,
            run_id=sim.run_id if sim else "unknown",
            agent_id=agent_id,
            sim_time=sim_time if sim_time is not None else (sim.t if sim else 0.0),
        )
        print(f"[DLQ] {reason} ({source_topic}) -> {'; '.join(errors[:3])}", flush=True)
        if self.connected:
            key_bytes = str(agent_id if agent_id is not None else "dlq").encode("utf-8")
            val_bytes = json.dumps(rec, ensure_ascii=False, default=str).encode("utf-8")
            try:
                self.queue.put_nowait((TOPICS["dlq"], key_bytes, val_bytes))
            except asyncio.QueueFull:
                self.stats["dropped"] += 1
        return rec

    def emit(
        self,
        topic_key: str,
        event_type: str,
        agent_id: int | None,
        payload: dict,
        sim=None,
        sim_time_emitted: float | None = None,
    ) -> bool:
        topic = TOPICS.get(topic_key, topic_key)
        sim_t = round(sim.t, 2) if sim else 0.0
        t_emitted = round(sim_time_emitted, 2) if sim_time_emitted is not None else sim_t
        envelope = {
            "schema_version": SCHEMA_VERSION,
            "run_id": sim.run_id if sim else "unknown",
            "mode": sim.mode if sim else ("baseline" if BASELINE_NO_LLM else "llm"),
            "exec_mode": sim.exec_mode if sim else EXEC_MODE,
            "seed": sim.seed if sim else SEED,
            "event_type": event_type,
            "ts_utc": datetime.now(timezone.utc).isoformat(),
            "sim_time_emitted": t_emitted,
            "sim_time_processed": sim_t,
            "tick": sim.tick if sim else 0,
            "day": sim.day if sim else 1,
            "phase": sim.phase() if sim else "matin",
            "clock": sim.clock() if sim else "06:00",
            "agent_id": agent_id,
            "payload": payload,
        }
        errors = validate_event(envelope)
        if errors:
            self.stats["schema_violations"] += 1
            self.emit_dlq(
                reason="schema_validation_failed",
                source_topic=topic,
                errors=errors,
                raw_event=envelope,
                sim=sim,
                agent_id=agent_id,
                sim_time=sim_t,
            )
            return False
        if not self.connected:
            return True
        key_bytes = str(agent_id if agent_id is not None else "global").encode("utf-8")
        val_bytes = json.dumps(envelope, ensure_ascii=False).encode("utf-8")
        try:
            self.queue.put_nowait((topic, key_bytes, val_bytes))
        except asyncio.QueueFull:
            self.stats["dropped"] += 1
        return True

    async def _worker(self) -> None:
        while True:
            topic, key_bytes, val_bytes = await self.queue.get()
            try:
                await self.producer.send(topic, value=val_bytes, key=key_bytes)
                self.stats["sent"] += 1
                self.stats["by_topic"][topic] = self.stats["by_topic"].get(topic, 0) + 1
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.stats["errors"] += 1
                if self.stats["errors"] <= 5:
                    print(f"[KAFKA] Erreur d'envoi sur {topic} : {type(e).__name__} {e}", flush=True)
            finally:
                self.queue.task_done()


EVENT_BUS = KafkaEventBus()
HISTORY_STORE: HistoryStore | None = None
SQLITE_SINK: KafkaSQLiteSink | None = None

PLACES = ["nord", "sud", "marche", "atelier", "puits", "dispensaire", "ecole", "maison"]
NARRATIVES = ("deni", "rumeur", "sanitaire")
NARRATIVE_LABELS = {
    "deni": "déni (simple rhume / exagéré)",
    "rumeur": "rumeur (eau du puits contaminée)",
    "sanitaire": "sanitaire (contacts rapprochés)",
}


def _strip_accents(raw: str) -> str:
    return "".join(
        c for c in unicodedata.normalize("NFD", str(raw).lower())
        if unicodedata.category(c) != "Mn"
    ).strip()


def match_place(raw: str, default: str) -> str:
    t = _strip_accents(raw)
    if t in PLACES:
        return t
    for p in PLACES:
        if p in t:
            return p
    if "chez" in t or "domicile" in t or "foyer" in t:
        return "maison"
    if "boutique" in t or "etal" in t:
        return "marche"
    return default


def match_narrative(raw: str, default: str) -> str:
    t = _strip_accents(raw)
    if "sanit" in t or "contact" in t or "dispensaire" in t or "hygiene" in t:
        return "sanitaire"
    if "rum" in t or "puits" in t or "eau" in t:
        return "rumeur"
    if "deni" in t or "rhume" in t or "invent" in t or "benin" in t:
        return "deni"
    return default


def parse_bool(val, default: bool) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    if isinstance(val, str):
        t = _strip_accents(val)
        if t in ("true", "oui", "yes", "1", "ouvert", "ouverte"):
            return True
        if t in ("false", "non", "no", "0", "ferme", "fermee"):
            return False
    return default


ROLES = ["commerçant", "ouvrier", "parent", "aîné", "soignante", "charismatique"]
ROLE_PLACE = {
    "commerçant": "marche",
    "ouvrier": "atelier",
    "parent": "ecole",
    "aîné": "puits",
    "soignante": "dispensaire",
    "charismatique": "marche",
    "enfant": "ecole",
}
ROLE_CONTEXT = {
    "commerçant": (
        "Tu tiens un étal au marché de Corvale et tu vis de chaque journée d'ouverture. "
        "Si tu fermes sans aide municipale, tu perds ta trésorerie et ne peux plus payer ton loyer ; "
        "si tu ouvres, tu t'exposes aux contacts du marché."
    ),
    "ouvrier": "Tu travailles à la journée à l'atelier pour faire vivre ton foyer.",
    "parent": (
        "Tu veilles sur tes enfants scolarisés à l'école de Corvale. "
        "Si la menace te paraît grave, tu peux décider de garder tes enfants à la maison."
    ),
    "aîné": "Tu es âgé, isolé et fragile ; tu crains les complications graves et tu dépends parfois des voisins.",
    "soignante": "Tu soignes les malades au dispensaire, tu dors sur place et tu tentes de faire passer les bons gestes.",
    "charismatique": "Les habitants t'écoutent beaucoup ; tu commentes l'actualité et tu contestes facilement les consignes.",
    "enfant": "Tu es un enfant scolarisé à l'école de Corvale.",
}
ROUTINES = {
    "commerçant": [["marche", "marche", "puits"], ["marche", "marche"]],
    "ouvrier": [["atelier", "marche", "atelier"], ["atelier", "puits"]],
    "parent": [["ecole", "marche", "ecole"], ["marche", "puits", "ecole"]],
    "aîné": [["puits", "sud", "maison"], ["nord", "puits", "maison"]],
    "soignante": [["dispensaire", "marche", "dispensaire"], ["dispensaire", "sud", "dispensaire"]],
    "charismatique": [["marche", "nord", "puits"], ["sud", "marche", "atelier"]],
    "enfant": [["ecole"], ["ecole"]],
}
BELIEFS = ["n'y croit pas", "doute", "y croit"]
PERSONALITIES = [
    "méfiant, croit difficilement ce qu'on lui raconte",
    "bavard, adore raconter ce qu'il entend",
    "craintif, s'inquiète vite",
    "sceptique, veut des preuves",
    "calme et réfléchi",
    "impulsif, réagit fort",
    "généreux, pense d'abord aux autres",
    "têtu, change rarement d'avis",
]
CHILD_PERSONALITIES = [
    "curieux et joueur, observe tout autour de lui",
    "timide et obéissant, écoute ses parents",
    "turbulent, court partout dans la cour de l'école",
    "rêveur et bavard avec ses camarades",
]
HEALTH_TXT = {
    "S": "tu te sens bien",
    "E": "tu te sens un peu fiévreux, sans être sûr de rien",
    "I": "tu as de la fièvre et tu es affaibli",
    "R": "tu as été malade mais tu es guéri",
}
DEFAULT_RUMOR = "l'eau du puits du quartier bas est contaminée"

SMALL_TALK = {
    "commerçant": ["Les affaires sont calmes aujourd'hui.", "Si je ferme mon étal, comment je paie mon loyer ?",
                   "Le conseil hésite à fermer le marché, moi je dois vendre."],
    "ouvrier": ["Grosse journée à l'atelier.", "Deux collègues avaient une drôle de fièvre ce matin.",
                "On ne peut pas s'arrêter de travailler pour un simple rhume."],
    "parent": ["Tu gardes tes enfants à la maison ou tu les envoies à l'école ?",
               "Les parents s'inquiètent devant l'école.", "On entend tout et son contraire en ville."],
    "aîné": ["De mon temps, la fièvre venait déjà du quartier bas.", "Je ne sors presque plus, je suis trop fragile.",
             "J'espère qu'un voisin passera m'apporter du pain."],
    "soignante": ["Ce n'est pas l'eau du puits, ce sont les contacts rapprochés !",
                  "Si vous avez de la fièvre, restez chez vous et évitez le marché.",
                  "Le dispensaire est débordé, protégez les plus âgés."],
    "charismatique": ["Cette fièvre grise, c'est exagéré pour nous faire peur !",
                      "On ne va pas fermer le marché et ruiner les commerçants !",
                      "Moi je sors tous les jours et je me porte très bien."],
    "enfant": ["On joue à chat après la classe ?", "Le maître nous a dit de bien nous laver les mains.",
               "J'ai faim, vivement qu'on rentre à la maison !", "Il y a moins d'élèves en classe aujourd'hui."],
}
GREETINGS = ["Bonjour ! Ça va ?", "Tiens, te voilà !", "Tu as des nouvelles de ton quartier ?",
             "On se voit plus tard ?"]
PLACE_TALK = {
    "marche": ["Plusieurs étals hésitent à fermer.", "Il y a moins de clients au marché."],
    "puits": ["Certains n'osent plus boire l'eau d'ici.", "Je remplis vite mon seau et je file."],
    "dispensaire": ["La salle d'attente ne désemplit pas.", "La soignante a l'air épuisée."],
    "ecole": ["Plusieurs parents ont gardé leurs enfants chez eux.", "Le maître attend des nouvelles du conseil."],
    "atelier": ["Deux ouvriers ne sont pas venus ce matin.", "La commande attend, on continue."],
    "maison": ["Restons prudents à la maison.", "On mange quoi ce soir ?"],
}


def parse(txt: str):
    think = ""
    m = re.search(r"<think>(.*?)</think>", txt, re.S)
    if m:
        think = m.group(1).strip()
        txt = txt.replace(m.group(0), "")
    m = re.search(r"\{.*\}", txt, re.S)
    if not m:
        return None, think
    try:
        return json.loads(m.group(0)), think
    except json.JSONDecodeError:
        return None, think


async def ask(client: httpx.AsyncClient, brain_name: str, system: str, user: str):
    """Appelle Gemini ou Groq via /chat/completions avec fallback modèle sur 503/404 et gestion 401/429."""
    cfg = BRAINS[brain_name]
    prov_name = cfg["provider"]
    prov = PROVIDERS.get(prov_name, {})
    api_key = prov.get("key", "").strip()
    if not api_key or "COLLE_TA_CLE" in api_key:
        raise ValueError(f"Clé API manquante pour {prov_name} (vérifie ton .env)")

    url = f"{prov['url']}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }

    candidates = [cfg["model"]]
    for fb in PROVIDER_FALLBACK_MODELS.get(prov_name, []):
        if fb not in candidates:
            candidates.append(fb)

    r = None
    last_err = None
    for model_name in candidates:
        body = {
            "model": model_name,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "temperature": 0.8,
            "max_tokens": cfg.get("max_tokens", 700),
            "response_format": {"type": "json_object"},
        }
        if cfg.get("reasoning_effort") and prov_name == "groq":
            body["reasoning_effort"] = cfg["reasoning_effort"]

        model_ok = False
        for attempt in range(2):
            try:
                r = await client.post(url, headers=headers, json=body, timeout=45)
                if r.status_code == 400:
                    body.pop("reasoning_effort", None)
                    body.pop("response_format", None)
                    r = await client.post(url, headers=headers, json=body, timeout=45)
                if r.status_code == 401:
                    _PROVIDER_COOLDOWN[prov_name] = time.monotonic() + 60.0
                    raise RuntimeError(
                        f"Clé API invalide (401) pour {prov_name} — régénère {prov_name.upper()}_API_KEY dans .env (pause 60s)"
                    )
                if r.status_code == 429:
                    if attempt < 1:
                        await asyncio.sleep(2.5)
                        continue
                    _PROVIDER_COOLDOWN[prov_name] = time.monotonic() + 20.0
                    raise RuntimeError(f"Quota/Rate limit 429 sur {prov_name} ({model_name}) -> pause 20s")
                if r.status_code in (404, 503, 504):
                    last_err = f"HTTP {r.status_code} sur {prov_name} ({model_name})"
                    break  # essaie le modèle fallback suivant
                r.raise_for_status()
                model_ok = True
                break
            except httpx.TimeoutException as e:
                last_err = f"Timeout sur {prov_name} ({model_name})"
                if attempt < 1:
                    await asyncio.sleep(2.0)
                    continue
                break
        if model_ok:
            break
    else:
        _PROVIDER_COOLDOWN[prov_name] = time.monotonic() + 15.0
        raise RuntimeError(f"Tous les modèles {prov_name} indisponibles ({last_err}) -> pause 15s")

    data = r.json()
    msg = data["choices"][0]["message"]
    content = msg.get("content") or ""
    thinking = msg.get("reasoning") or msg.get("reasoning_content") or ""
    usage = data.get("usage") or {}
    prompt_toks = int(usage.get("prompt_tokens") or max(1, (len(system) + len(user)) // 4))
    raw_comp = int(usage.get("completion_tokens") or 0)
    raw_total = int(usage.get("total_tokens") or 0)
    if raw_comp == 0 and raw_total > prompt_toks:
        comp_toks = raw_total - prompt_toks
    else:
        comp_toks = raw_comp or max(1, (len(content) + len(thinking)) // 4)
    return content, thinking, prompt_toks, comp_toks


def p_event(rate_per_day: float, dt_days: float) -> float:
    return 1.0 - math.exp(-max(0.0, rate_per_day) * dt_days)


class Sim:
    def __init__(
        self,
        client: httpx.AsyncClient,
        baseline: bool | None = None,
        seed: int | None = None,
        merchant_aid: bool | None = None,
        exec_mode: str | None = None,
    ):
        self.baseline = BASELINE_NO_LLM if baseline is None else bool(baseline)
        self.seed = SEED if seed is None else int(seed)
        self.merchant_aid = MERCHANT_AID_INIT if merchant_aid is None else bool(merchant_aid)
        raw_exec = EXEC_MODE if exec_mode is None else str(exec_mode).strip().lower()
        self.exec_mode = raw_exec if raw_exec in ("sync", "async") else "async"
        self.mode = "baseline" if self.baseline else "llm"
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        suffix = f"_{RUN_TAG}" if RUN_TAG else ""
        aid_tag = "_aid" if self.merchant_aid else ""
        self.run_id = f"{self.mode}_{self.exec_mode}_seed{self.seed}{aid_tag}{suffix}_{ts}"

        random.seed(self.seed)
        self.client = client
        self.t = 0.0
        self.tick = 0
        self.msg_total = 0
        self.speed = 1.0
        self.out_msgs = []
        self.tasks = set()
        self.inflight = {}
        self.rumor_text = DEFAULT_RUMOR
        self.official = ""
        self.event_seq = 0
        self.last_event: dict | None = None
        self.rag = RagMemory("", EMBED_MODEL, RAG_MODE, run_id=self.run_id) if (RAG_ON and not self.baseline) else None

        self.tokens_prompt = 0
        self.tokens_completion = 0
        self.tokens_by_model = {k: 0 for k in BRAINS}
        self.llm_calls = 0
        self.llm_errors = 0
        self.llm_latency_sum = 0.0
        self.decision_sim_lag_sum = 0.0
        self.decision_applied_count = 0

        # État de la barrière synchrone (C4 / C5)
        self.sync_waiting = False
        self.sync_task = None
        self.sync_done = 0
        self.sync_total = 0
        self.sync_rounds = 0
        self.sync_wait_total_sec = 0.0
        self.sync_force = False
        self.last_sync_t = -1e9

        self.agents = []
        self.households = []
        self._build_population_and_households()

        # Patient zéro fidèle à Corvale : deux ouvriers arrivent malades, rumeur partie du quartier Sud
        adults = [a for a in self.agents if a["role"] != "enfant"]
        workers = [a for a in adults if a["role"] == "ouvrier"]
        patient_zeros = workers[:2] if len(workers) >= 2 else adults[:2]
        for pz in patient_zeros:
            pz["health"] = "I"
            pz["belief"] = 1
            self.remember(pz, "arrive à l'atelier avec une forte fièvre inconnue", 0.9)

        sud_cands = [a for a in adults if a["district"] == "sud" and a["role"] != "soignante" and a["health"] == "S"]
        rumor_starter = sud_cands[0] if sud_cands else adults[min(3, len(adults) - 1)]
        rumor_starter["rumor"] = True
        rumor_starter["belief"] = 1
        rumor_starter["narrative"] = "rumeur"
        self.remember(rumor_starter, f"a entendu dire au quartier bas que {self.rumor_text}", 0.9)

        for a in self.agents:
            a["trigger"] = (not a["no_llm"]) and (a["health"] == "I" or a["rumor"] or a["role"] == "commerçant")

        n = float(len(self.agents))
        i0 = sum(1 for a in self.agents if a["health"] == "I")
        self.ref = {"S": n - i0, "E": 0.0, "I": float(i0), "R": 0.0, "D": 0.0}
        self.contact_sum, self.contact_n = 0.0, 0

        print(
            f"[SIM] Démarrage run_id={self.run_id} | mode={self.mode} | exec={self.exec_mode} | seed={self.seed} | "
            f"agents={len(self.agents)} | aide_commercants={self.merchant_aid}",
            flush=True,
        )
        EVENT_BUS.emit(
            "epidemio",
            "simulation_started",
            None,
            {
                "run_id": self.run_id,
                "mode": self.mode,
                "exec_mode": self.exec_mode,
                "baseline": self.baseline,
                "merchant_aid": self.merchant_aid,
                "seed": self.seed,
                "sync_every_sim_sec": SYNC_EVERY_SIM_SEC,
                "total_agents": len(self.agents),
                "adults": len(adults),
                "children": len(self.agents) - len(adults),
                "households": len(self.households),
                "initial_infected": [a["id"] for a in self.agents if a["health"] == "I"],
                "initial_rumor": [a["id"] for a in self.agents if a["rumor"]],
            },
            sim=self,
        )

    def _build_population_and_households(self):
        next_house_id = 0
        parents = []
        role_district_counter = Counter()

        for i in range(N_AGENTS):
            role = ROLES[i % len(ROLES)]
            agent_id = i + 1

            if role == "soignante":
                district = "nord"
                house_id = -1
                start_place = "dispensaire"
                home_label = "Dispensaire · Quartier Nord (logement de fonction)"
                trust = 0.95
            else:
                # Répartition équilibrée Nord / Sud par rôle (chaque foyer est strictement dédié à 1 adulte + ses enfants)
                district = "nord" if (role_district_counter[role] % 2 == 0) else "sud"
                role_district_counter[role] += 1
                house_id = next_house_id
                next_house_id += 1
                district_lbl = "Quartier Nord" if district == "nord" else "Quartier Sud"
                start_place = "marche" if role == "commerçant" else "maison"
                home_label = f"Maison {house_id + 1:02d} ({district_lbl}) · Foyer Agent {agent_id:02d} ({role})"
                trust = TRUST_BY_DISTRICT[district]
                self.households.append({
                    "id": house_id,
                    "district": district,
                    "label": home_label,
                    "owner_id": agent_id,
                    "owner_role": role,
                    "trust_dispensary": trust,
                    "beds": 1,
                    "members": [agent_id],
                })

            init_narrative = "sanitaire" if role == "soignante" else "deni"
            init_belief = 2 if role == "soignante" else 0
            is_merchant = role == "commerçant"

            a = {
                "id": agent_id,
                "name": f"Agent {agent_id:02d}",
                "role": role,
                "district": district,
                "trust_dispensary": trust,
                "place": start_place,
                "health": "S",
                "rumor": False,
                "belief": init_belief,
                "narrative": init_narrative,
                "shop_open": is_merchant,
                "cash_days": 2.0 if is_merchant else 0.0,
                "keep_kids_home": False,
                "intention": "ouvrir son étal au marché" if is_merchant else "se réveiller",
                "reasoning": "[baseline] En attente de routine." if self.baseline else "",
                "memory": [],
                "recalled": [],
                "brain": "baseline" if self.baseline else BRAIN_BY_ID.get(agent_id, BRAIN_BY_ROLE[role]),
                "perso": PERSONALITIES[i % len(PERSONALITIES)],
                "house": house_id,
                "home_label": home_label,
                "parent_id": -1,
                "no_llm": self.baseline,
                "susceptibility": 1.0,
                "tokens_used": 0,
                "plan": list(random.choice(ROUTINES[role])),
                "plan_i": 0 if is_merchant else -1,
                "stay_until": random.uniform(4, 16),
                "trigger": False,
                "thinking": False,
                "last_think": -1e9,
                "last_say": "",
                "last_say_t": -1e9,
                "llm_plan": False,
            }
            self.agents.append(a)
            if role == "parent":
                parents.append(a)

        next_id = N_AGENTS + 1
        for p_idx, parent in enumerate(parents):
            n_kids = 2 if len(parents) <= 2 else random.randint(1, 2)
            hh = next((h for h in self.households if h["id"] == parent["house"]), None)
            district_lbl = "Quartier Nord" if parent["district"] == "nord" else "Quartier Sud"
            if hh is not None:
                hh["beds"] = 1 + n_kids
                hh["label"] = (
                    f"Maison {hh['id'] + 1:02d} ({district_lbl}) · Famille {parent['name']} "
                    f"(parent + {n_kids} enfant{'s' if n_kids > 1 else ''})"
                )
                parent["home_label"] = hh["label"]
            for k in range(n_kids):
                kid_id = next_id
                next_id += 1
                kid_label = hh["label"] if hh else parent["home_label"]
                kid = {
                    "id": kid_id,
                    "name": f"Enfant {kid_id:02d}",
                    "role": "enfant",
                    "district": parent["district"],
                    "trust_dispensary": parent["trust_dispensary"],
                    "place": "maison",
                    "health": "S",
                    "rumor": False,
                    "belief": 0,
                    "narrative": "deni",
                    "shop_open": False,
                    "cash_days": 0.0,
                    "keep_kids_home": False,
                    "intention": "se préparer pour l'école",
                    "reasoning": (
                        f"[règle · 0 token] Enfant de {parent['name']} ({kid_label}). "
                        "Va à l'école en journée sauf s'il est malade ou confiné par son parent."
                    ),
                    "memory": [],
                    "recalled": [],
                    "brain": "regles",
                    "perso": CHILD_PERSONALITIES[(p_idx + k) % len(CHILD_PERSONALITIES)],
                    "house": parent["house"],
                    "home_label": kid_label,
                    "parent_id": parent["id"],
                    "no_llm": True,
                    "susceptibility": CHILD_VULNERABILITY,
                    "tokens_used": 0,
                    "plan": ["ecole"],
                    "plan_i": 0,
                    "stay_until": random.uniform(2, 10),
                    "trigger": False,
                    "thinking": False,
                    "last_think": -1e9,
                    "last_say": "",
                    "last_say_t": -1e9,
                    "llm_plan": False,
                }
                self.agents.append(kid)
                if hh is not None:
                    hh["members"].append(kid_id)

        while next_house_id < MIN_HOUSES:
            district = "nord" if next_house_id % 2 == 0 else "sud"
            district_lbl = "Quartier Nord" if district == "nord" else "Quartier Sud"
            self.households.append({
                "id": next_house_id,
                "district": district,
                "label": f"Maison {next_house_id + 1:02d} ({district_lbl}) · Logement vacant",
                "owner_id": -1,
                "owner_role": "vacant",
                "trust_dispensary": TRUST_BY_DISTRICT[district],
                "beds": 1,
                "members": [],
            })
            next_house_id += 1

    @property
    def day(self):
        return int(self.t // DAY_SEC) + 1

    def frac(self):
        return (self.t % DAY_SEC) / DAY_SEC

    def phase(self):
        f = self.frac()
        if f < 0.35:
            return "matin"
        if f < 0.70:
            return "après-midi"
        if f < 0.85:
            return "soir"
        return "nuit"

    def clock(self):
        f = self.frac()
        h = 6.0
        for f0, f1, h0, h1 in ((0, .35, 6, 12), (.35, .70, 12, 18), (.70, .85, 18, 22), (.85, 1, 22, 30)):
            if f < f1:
                h = h0 + (f - f0) / (f1 - f0) * (h1 - h0)
                break
        hh = int(h) % 24
        mm = int((h - int(h)) * 60) // 5 * 5
        return f"{hh:02d}:{mm:02d}"

    def sim_hour(self) -> float:
        f = self.frac()
        for f0, f1, h0, h1 in ((0, .35, 6, 12), (.35, .70, 12, 18), (.70, .85, 18, 22), (.85, 1, 22, 30)):
            if f < f1:
                return round(h0 + (f - f0) / (f1 - f0) * (h1 - h0), 2)
        return 24.0

    def half_days(self):
        return int(self.t // (DAY_SEC / 2))

    def remember(self, a, text, importance=0.5):
        entry = f"J{self.day} {self.clock()} · {text}"
        a["memory"].insert(0, entry)
        del a["memory"][8:]
        if self.rag and not a.get("no_llm", False):
            self.rag.add(a["id"], entry, self.day, self.half_days(), importance)

    def living(self):
        return [a for a in self.agents if a["health"] != "D"]

    def home_place(self, a) -> str:
        return "dispensaire" if a["role"] == "soignante" else "maison"

    def same_spot(self, a):
        return [
            b for b in self.agents
            if b is not a and b["health"] != "D" and b["place"] == a["place"]
            and (a["place"] != "maison" or b["house"] == a["house"])
        ]

    def go(self, a, place, why=""):
        if place == "maison" and a["role"] == "soignante":
            place = "dispensaire"
        prev_place = a["place"]
        if prev_place != place:
            a["place"] = place
            EVENT_BUS.emit(
                "deplacements",
                "agent_moved",
                a["id"],
                {
                    "name": a["name"],
                    "role": a["role"],
                    "district": a["district"],
                    "house": a["house"],
                    "from_place": prev_place,
                    "to_place": place,
                    "reason": why or "programme",
                },
                sim=self,
            )
        if place == "dispensaire" and a["role"] == "soignante":
            a["intention"] = "rester au dispensaire"
        elif place == "maison":
            a["intention"] = "rentrer chez soi"
        elif place == "marche" and a["role"] == "commerçant" and a["shop_open"]:
            a["intention"] = "tenir son étal au marché"
        else:
            a["intention"] = f"aller à {place}"
        if why:
            a["intention"] += f" ({why})"

    def update_economy(self, dt_days: float):
        """Met à jour la trésorerie des commerçants en journée selon ouverture/fermeture et aide municipale."""
        if self.phase() not in ("matin", "après-midi"):
            return
        for a in self.living():
            if a["role"] != "commerçant":
                continue
            if a["shop_open"] and a["place"] == "marche":
                a["cash_days"] = min(5.0, round(a["cash_days"] + 0.45 * dt_days, 3))
            elif not a["shop_open"]:
                if not self.merchant_aid:
                    a["cash_days"] = max(0.0, round(a["cash_days"] - 1.0 * dt_days, 3))
                    # Alerte trésorerie critique : réveille la réflexion LLM du commerçant
                    if a["cash_days"] <= 0.6 and not a.get("no_llm", False):
                        a["trigger"] = True

    def baseline_decide(self, a):
        home = self.home_place(a)
        if a["role"] == "soignante":
            a["narrative"] = "sanitaire"
        elif self.official and a["trust_dispensary"] >= 0.5:
            a["narrative"] = "sanitaire"
        elif a["rumor"]:
            a["narrative"] = "rumeur"
        else:
            a["narrative"] = "deni"

        if a["role"] == "commerçant":
            must_close = (a["health"] == "I") or (
                a["belief"] >= 2 and (self.merchant_aid or a["cash_days"] >= 1.2)
            )
            a["shop_open"] = not must_close
            if a["shop_open"]:
                a["plan"] = ["marche", "marche"]
                a["reasoning"] = (
                    f"[baseline · règle] Trésorerie={a['cash_days']:.1f}j, aide={self.merchant_aid} "
                    "-> garde la boutique ouverte au marché."
                )
            else:
                a["plan"] = [home, home]
                a["reasoning"] = (
                    f"[baseline · règle] Malade ou menace forte (trésorerie={a['cash_days']:.1f}j) "
                    "-> ferme mécaniquement la boutique."
                )
        elif a["role"] == "parent":
            dead = sum(1 for x in self.agents if x["health"] == "D")
            a["keep_kids_home"] = (a["health"] == "I") or (a["belief"] >= 2 and dead >= 1)
            if a["health"] == "I":
                a["plan"] = [home, home]
                a["reasoning"] = "[baseline · règle] Malade (I) -> reste chez soi et garde les enfants."
            elif a["keep_kids_home"]:
                a["plan"] = [home, "marche"]
                a["reasoning"] = "[baseline · règle] Décès signalé + croyance 2/2 -> garde les enfants à la maison."
            else:
                a["plan"] = list(random.choice(ROUTINES[a["role"]]))
                a["reasoning"] = "[baseline · règle] Routine parent normale -> enfants à l'école."
        elif a["health"] == "I":
            a["plan"] = [home, home]
            a["reasoning"] = f"[baseline · règle] Malade (I) -> isolement mécanique à {home}."
        elif a["belief"] >= 2 and a["role"] != "soignante" and random.random() < 0.65:
            a["plan"] = [home, ROLE_PLACE[a["role"]]]
            a["reasoning"] = "[baseline · règle] Croyance = 2/2 -> réduction mécanique des sorties (65 %)."
        else:
            a["plan"] = list(random.choice(ROUTINES[a["role"]]))
            a["reasoning"] = (
                f"[baseline · règle] Routine fixe ({a['role']}), croyance {a['belief']}/2, "
                "aucun arbitrage sémantique."
            )
        a["plan_i"] = 0
        a["llm_plan"] = False

    def next_step(self, a):
        a["plan_i"] += 1
        if a["plan_i"] >= len(a["plan"]):
            if self.baseline and a["role"] != "enfant":
                self.baseline_decide(a)
            else:
                if a["role"] == "commerçant":
                    a["plan"] = ["marche", "marche"] if a["shop_open"] else ["maison", "maison"]
                else:
                    a["plan"] = list(random.choice(ROUTINES[a["role"]]))
                    if a["belief"] >= 2 and a["role"] != "soignante" and random.random() < 0.6:
                        a["plan"] = ["maison"] + a["plan"][:1]
                a["plan_i"] = 0
                a["llm_plan"] = False
                if not a.get("no_llm", False):
                    a["trigger"] = True
        a["stay_until"] = self.t + random.uniform(STAY_MIN, STAY_MAX)
        dest = a["plan"][a["plan_i"]]
        home = self.home_place(a)
        if a["health"] == "I" and dest != home and random.random() < 0.5:
            if a["role"] == "commerçant":
                a["shop_open"] = False
            self.go(a, home, "trop fiévreux")
        else:
            why = "boutique ouverte" if (a["role"] == "commerçant" and dest == "marche" and a["shop_open"]) else ""
            if a["role"] == "commerçant" and dest == "maison" and not a["shop_open"]:
                why = "boutique fermée"
            self.go(a, dest, why)

    def move_all(self):
        ph = self.phase()
        by_id = {a["id"]: a for a in self.agents}

        for a in self.agents:
            home = self.home_place(a)
            if a["health"] == "D":
                a["place"], a["intention"] = home, "—"
                if a["role"] == "commerçant":
                    a["shop_open"] = False
                continue

            if a["role"] == "enfant":
                parent = by_id.get(a["parent_id"])
                parent_keeps_home = bool(parent and parent["health"] != "D" and parent.get("keep_kids_home", False))
                if a["health"] == "I":
                    self.go(a, "maison", "malade, reste à la maison")
                    a["reasoning"] = "[règle · 0 token] Enfant malade (I) -> isolement à la maison."
                    a["stay_until"] = self.t + random.uniform(STAY_MIN, STAY_MAX)
                elif parent_keeps_home:
                    self.go(a, "maison", f"gardé à la maison par {parent['name']}")
                    a["reasoning"] = (
                        f"[règle · 0 token] {parent['name']} a décidé de garder ses enfants à la maison "
                        "(couplage agent LLM -> agent à règles)."
                    )
                    a["stay_until"] = self.t + random.uniform(STAY_MIN, STAY_MAX)
                elif ph in ("matin", "après-midi"):
                    if a["place"] != "ecole":
                        self.go(a, "ecole", "heure de classe")
                    a["reasoning"] = (
                        f"[règle · 0 token] Enfant sain et {parent['name'] if parent else 'parent'} "
                        "l'autorise à aller à l'école."
                    )
                    a["stay_until"] = self.t + random.uniform(STAY_MIN, STAY_MAX)
                else:
                    if a["place"] != "maison":
                        self.go(a, "maison", "rentrer chez ses parents")
                    a["stay_until"] = self.t + random.uniform(0, 15)
                continue

            if ph == "nuit":
                if a["place"] != home:
                    why = "garde de nuit / repos" if home == "dispensaire" else "il fait nuit"
                    self.go(a, home, why)
                a["stay_until"] = self.t + random.uniform(0, 20)
                continue
            if ph == "soir" and a["place"] != home and self.t >= a["stay_until"] and random.random() < 0.5:
                self.go(a, home, "fin de journée")
                a["stay_until"] = self.t + random.uniform(STAY_MIN, STAY_MAX)
                continue
            if self.t >= a["stay_until"]:
                self.next_step(a)

    def disease(self, dt_days):
        inf_place, inf_house = {}, {}
        for a in self.agents:
            if a["health"] == "I":
                if a["place"] == "maison":
                    inf_house[a["house"]] = inf_house.get(a["house"], 0) + 1
                else:
                    inf_place[a["place"]] = inf_place.get(a["place"], 0) + 1
        for a in self.agents:
            h = a["health"]
            sus = float(a.get("susceptibility", 1.0))
            if h == "S":
                if a["place"] == "maison":
                    n, beta = inf_house.get(a["house"], 0), CONTAGION * HOME_FACTOR * sus
                else:
                    n, beta = inf_place.get(a["place"], 0), CONTAGION * sus
                if n and random.random() < p_event(beta * n, dt_days):
                    a["health"] = "E"
                    where = "à la maison" if a["place"] == "maison" else f"à {a['place']}"
                    self.remember(a, f"contact rapproché avec un malade {where}", 0.8)
                    EVENT_BUS.emit(
                        "epidemio",
                        "health_transition",
                        a["id"],
                        {
                            "name": a["name"],
                            "role": a["role"],
                            "district": a["district"],
                            "house": a["house"],
                            "place": a["place"],
                            "from": "S",
                            "to": "E",
                            "infected_nearby": n,
                        },
                        sim=self,
                    )
            elif h == "E":
                if random.random() < p_event(1.0 / INCUBATION_DAYS, dt_days):
                    a["health"] = "I"
                    a["belief"] = 2
                    if not a.get("no_llm", False):
                        a["trigger"] = True
                    self.remember(a, "a de la fièvre grise", 0.9)
                    EVENT_BUS.emit(
                        "epidemio",
                        "health_transition",
                        a["id"],
                        {
                            "name": a["name"],
                            "role": a["role"],
                            "district": a["district"],
                            "house": a["house"],
                            "place": a["place"],
                            "from": "E",
                            "to": "I",
                        },
                        sim=self,
                    )
            elif h == "I":
                if random.random() < p_event(DEATH_RATE, dt_days):
                    a["health"] = "D"
                    if a["role"] == "commerçant":
                        a["shop_open"] = False
                    EVENT_BUS.emit(
                        "epidemio",
                        "health_transition",
                        a["id"],
                        {
                            "name": a["name"],
                            "role": a["role"],
                            "district": a["district"],
                            "house": a["house"],
                            "place": a["place"],
                            "from": "I",
                            "to": "D",
                        },
                        sim=self,
                    )
                    for b in self.living():
                        if (b["house"] != -1 and b["house"] == a["house"]) or b["place"] == a["place"] or b["district"] == a["district"]:
                            self.remember(b, f"{a['name']} ({a['role']}) est mort de la fièvre grise", 1.0)
                            if not b.get("no_llm", False):
                                b["trigger"] = True
                elif random.random() < p_event(1.0 / RECOVERY_DAYS, dt_days):
                    a["health"] = "R"
                    if not a.get("no_llm", False):
                        a["trigger"] = True
                    self.remember(a, "se sent guéri de la fièvre", 0.8)
                    EVENT_BUS.emit(
                        "epidemio",
                        "health_transition",
                        a["id"],
                        {
                            "name": a["name"],
                            "role": a["role"],
                            "district": a["district"],
                            "house": a["house"],
                            "place": a["place"],
                            "from": "I",
                            "to": "R",
                        },
                        sim=self,
                    )

    def reference_curve(self, dt_days):
        living = self.living()
        n_total = float(len(self.agents))
        if self.day == 1 and living:
            out = [a for a in living if a["place"] != "maison"]
            if out:
                self.contact_sum += sum(len(self.same_spot(a)) for a in out) / len(living)
                self.contact_n += 1
        k = self.contact_sum / self.contact_n if self.contact_n else max(1.0, (n_total - 1) / 5)
        r = self.ref
        beta = CONTAGION * k
        new_e = beta * r["S"] * r["I"] / n_total * dt_days
        new_i = r["E"] / INCUBATION_DAYS * dt_days
        new_r = r["I"] / RECOVERY_DAYS * dt_days
        new_d = r["I"] * DEATH_RATE * dt_days
        r["S"] -= new_e
        r["E"] += new_e - new_i
        r["I"] += new_i - new_r - new_d
        r["R"] += new_r
        r["D"] += new_d

    def small_line(self, a):
        fresh = a["last_say"] and self.t - a["last_say_t"] < 90
        if fresh and random.random() < 0.5:
            return a["last_say"], True
        if a["rumor"] and random.random() < 0.6:
            return random.choice([
                f"Paraît que {self.rumor_text}.",
                f"Fais attention, on dit que {self.rumor_text}.",
                f"Tu as entendu ? {self.rumor_text[0].upper()}{self.rumor_text[1:]} !",
            ]), False
        if a["health"] == "I" and random.random() < 0.7:
            return random.choice([
                "J'ai de la fièvre, garde tes distances.",
                "Je tousse depuis ce matin...",
                "J'ai la tête qui tourne.",
            ]), False
        if a["health"] == "E" and random.random() < 0.4:
            return "Je me sens un peu bizarre aujourd'hui.", False
        if self.official and a["belief"] >= 1 and random.random() < 0.25:
            return f"Le dispensaire a dit : {self.official}", False
        if a["belief"] >= 2 and random.random() < 0.4:
            return random.choice([
                "Il faudrait rester chez soi, ça devient sérieux.",
                "Je n'aime pas ça, il y a de plus en plus de malades.",
            ]), False
        if a["belief"] == 0 and random.random() < 0.25:
            return "Tout ça, c'est des histoires, la vie continue.", False
        pool = SMALL_TALK.get(a["role"], GREETINGS) + GREETINGS + PLACE_TALK.get(a["place"], [])
        return random.choice(pool), False

    def deliver(self, a, r, text, from_llm):
        self.msg_total += 1
        self.out_msgs.append({"from": a["id"], "to": r["id"], "text": text, "rumor": a["rumor"]})
        EVENT_BUS.emit(
            "dialogues",
            "message_sent",
            a["id"],
            {
                "from_id": a["id"],
                "from_name": a["name"],
                "from_role": a["role"],
                "from_district": a["district"],
                "to_id": r["id"],
                "to_name": r["name"],
                "to_role": r["role"],
                "to_district": r["district"],
                "place": a["place"],
                "house": a["house"],
                "text": text,
                "rumor": a["rumor"],
                "from_llm": from_llm,
            },
            sim=self,
        )
        important = from_llm or a["rumor"] or a["health"] == "I" or "dispensaire" in text
        if important:
            self.remember(r, f"écoute {a['name']} ({a['role']}) : « {text} »")
        new_rumor = False
        if a["rumor"] and not r["rumor"] and random.random() < 0.35:
            r["rumor"] = True
            r["belief"] = max(r["belief"], 1)
            if r["narrative"] == "deni":
                r["narrative"] = "rumeur"
            new_rumor = True
            EVENT_BUS.emit(
                "dialogues",
                "rumor_transmitted",
                r["id"],
                {
                    "name": r["name"],
                    "district": r["district"],
                    "source_id": a["id"],
                    "source_name": a["name"],
                    "place": r["place"],
                    "rumor_text": self.rumor_text,
                },
                sim=self,
            )
        elif a["health"] == "I" and random.random() < 0.2:
            r["belief"] = min(2, r["belief"] + 1)
        if not r.get("no_llm", False):
            if new_rumor or (from_llm and random.random() < 0.5) or (important and random.random() < 0.15):
                r["trigger"] = True

    def chatter(self, dt):
        p = min(1.0, dt / CHAT_EVERY_SEC)
        for a in self.living():
            if a["thinking"] and random.random() < 0.7:
                continue
            if random.random() >= p:
                continue
            others = self.same_spot(a)
            if not others:
                continue
            r = random.choice(others)
            text, from_llm = self.small_line(a)
            self.deliver(a, r, text, from_llm)

    def schedule_thinking(self):
        if self.baseline:
            return
        if self.exec_mode == "sync":
            self._maybe_start_sync_round()
            return
        total = sum(self.inflight.values())
        now_mono = time.monotonic()
        cands = [
            a for a in self.living()
            if not a.get("no_llm", False) and not a["thinking"] and (
                (a["trigger"] and self.t - a["last_think"] >= THINK_MIN_SEC)
                or self.t - a["last_think"] >= THINK_EVERY_SEC
            )
        ]
        cands.sort(key=lambda a: (not a["trigger"], a["last_think"]))
        for a in cands:
            if total >= MAX_THINK:
                break
            prov_name = BRAINS.get(a["brain"], {}).get("provider", "")
            if _PROVIDER_COOLDOWN.get(prov_name, 0.0) > now_mono:
                continue
            if self.inflight.get(a["brain"], 0) >= PARALLEL:
                continue
            a["thinking"] = True
            a["trigger"] = False
            self.inflight[a["brain"]] = self.inflight.get(a["brain"], 0) + 1
            total += 1
            task = asyncio.create_task(self.think(a))
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)

    def _maybe_start_sync_round(self):
        if self.sync_waiting or self.baseline:
            return
        due = self.sync_force or (self.tick == 1) or ((self.t - self.last_sync_t) >= SYNC_EVERY_SIM_SEC)
        if not due:
            return
        targets = [a for a in self.living() if not a.get("no_llm", False)]
        if not targets:
            return
        self.sync_waiting = True
        self.sync_force = False
        self.sync_done = 0
        self.sync_total = len(targets)
        self.last_sync_t = self.t
        task = asyncio.create_task(self._run_sync_round(targets))
        self.sync_task = task
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _run_sync_round(self, targets: list[dict]):
        """Barrière synchrone (C4) : l'horloge simulée reste figée jusqu'à ce que tous les agents LLM décident."""
        t_wall_start = time.monotonic()
        t_barrier = self.t
        provider_sems = {
            "gemini": asyncio.Semaphore(1),
            "groq": asyncio.Semaphore(2),
        }
        provider_pace = {"gemini": 0.35, "groq": 0.15}
        results: list[tuple[dict, dict | None]] = []

        for a in targets:
            a["thinking"] = True
            a["trigger"] = False
            self.inflight[a["brain"]] = self.inflight.get(a["brain"], 0) + 1

        async def _decide_one(a: dict):
            prov = BRAINS.get(a["brain"], {}).get("provider", "groq")
            sem = provider_sems.get(prov)
            d = None
            try:
                if sem is not None:
                    async with sem:
                        d = await asyncio.wait_for(self.decide(a), timeout=SYNC_TIMEOUT_SEC)
                        await asyncio.sleep(provider_pace.get(prov, 0.15))
                else:
                    d = await asyncio.wait_for(self.decide(a), timeout=SYNC_TIMEOUT_SEC)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"[SYNC ECHEC] {a['name']} : {type(e).__name__} {e}", flush=True)
            finally:
                a["thinking"] = False
                a["last_think"] = t_barrier
                self.inflight[a["brain"]] = max(0, self.inflight.get(a["brain"], 1) - 1)
                self.sync_done += 1
            results.append((a, d))

        try:
            await asyncio.gather(*(_decide_one(a) for a in targets))
            decided = 0
            for a, d in results:
                if d:
                    self.apply_decision(a, d)
                    decided += 1
            wall_wait = round(time.monotonic() - t_wall_start, 2)
            self.sync_rounds += 1
            self.sync_wait_total_sec = round(self.sync_wait_total_sec + wall_wait, 2)
            failed = len(targets) - decided
            EVENT_BUS.emit(
                "metriques",
                "sync_barrier_completed",
                None,
                {
                    "round": self.sync_rounds,
                    "sim_time_t": round(t_barrier, 2),
                    "wall_wait_sec": wall_wait,
                    "agents_total": len(targets),
                    "agents_decided": decided,
                    "agents_failed": failed,
                },
                sim=self,
                sim_time_emitted=t_barrier,
            )
            print(
                f"[SYNC] Barrière #{self.sync_rounds} terminée en {wall_wait:.1f}s "
                f"(t_sim={t_barrier:.0f}s, J{self.day} {self.clock()}) : {decided}/{len(targets)} décisions",
                flush=True,
            )
        except asyncio.CancelledError:
            raise
        finally:
            for a in targets:
                if a.get("thinking", False):
                    a["thinking"] = False
                    self.inflight[a["brain"]] = max(0, self.inflight.get(a["brain"], 1) - 1)
            self.sync_waiting = False
            self.sync_task = None

    async def think(self, a):
        try:
            health_before = a["health"]
            d = await self.decide(a)
            if d:
                self.apply_decision(a, d)
                if a["health"] != health_before:
                    a["trigger"] = True
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[ECHEC] {a['name']} : {type(e).__name__} {e}", flush=True)
        finally:
            a["thinking"] = False
            a["last_think"] = self.t
            self.inflight[a["brain"]] = max(0, self.inflight.get(a["brain"], 1) - 1)

    async def decide(self, a):
        cfg = BRAINS[a["brain"]]
        model = cfg["model"]
        t_decision_start = self.t
        district_lbl = "Quartier Nord (proche du dispensaire)" if a["district"] == "nord" else "Quartier Sud / Quartier Bas (proche du puits)"
        trust_lbl = "élevée" if a["trust_dispensary"] >= 0.6 else "faible (tu te méfies facilement des autorités)"
        home_desc = (
            "Tu vis et dors au dispensaire dans le Quartier Nord."
            if a["role"] == "soignante"
            else f"Tu habites dans ta maison ({a['home_label']}), dans le {district_lbl}."
        )
        role_ctx = ROLE_CONTEXT.get(a["role"], "")
        system = (
            f"Tu es {a['name']}, {a['role']} à Corvale. Personnalité : {a['perso']}. "
            f"{role_ctx} {home_desc} Ta confiance envers le dispensaire est {trust_lbl}. "
            "Une fièvre inconnue (« la fièvre grise ») circule en ville. "
            "Tu raisonnes comme un vrai habitant avec ses intérêts et ses doutes, PAS comme un assistant médical neutre. "
            "Réponds uniquement par un objet JSON valide en français."
        )
        here = self.same_spot(a)
        sick_here = sum(1 for b in here if b["health"] == "I")
        sick_known = sum(1 for b in self.agents if b["health"] in ("I", "D"))
        dead = sum(1 for b in self.agents if b["health"] == "D")
        rumor = f"Tu as entendu dire que {self.rumor_text}. " if a["rumor"] else ""
        official = f"Le dispensaire a annoncé : « {self.official} ». " if self.official else ""

        extra_situation = ""
        extra_json = ""
        if a["role"] == "commerçant":
            aid_txt = (
                "ACTIVE (la ville compense tes pertes si tu fermes)"
                if self.merchant_aid
                else "AUCUNE (chaque jour fermé consomme 1 jour de réserve)"
            )
            extra_situation = (
                f"Situation économique de ton étal au marché : boutique actuellement "
                f"{'OUVERTE' if a['shop_open'] else 'FERMÉE'}, trésorerie restante = {a['cash_days']:.1f} jour(s), "
                f"aide municipale = {aid_txt}.\n"
            )
            extra_json = ', "open_shop": <true si tu ouvres ton étal au marché, false si tu fermes>'
        elif a["role"] == "parent":
            kids = [k for k in self.agents if k["parent_id"] == a["id"] and k["health"] != "D"]
            kids_sick = sum(1 for k in kids if k["health"] == "I")
            extra_situation = (
                f"Famille : tu as {len(kids)} enfant(s) (dont {kids_sick} malade(s)), actuellement "
                f"{'gardés à la maison' if a['keep_kids_home'] else 'scolarisés à l école'}.\n"
            )
            extra_json = ', "keep_kids_home": <true pour garder tes enfants à la maison, false pour les laisser aller à l école>'

        mem = "\n".join(a["memory"][:6]) or "rien de particulier"
        if self.rag:
            recent = a["memory"][:2]
            hits = []
            try:
                query = (
                    f"Je suis à {a['place']} ({a['district']}). {HEALTH_TXT.get(a['health'], '')}. "
                    f"{rumor}{official}{a['memory'][0] if a['memory'] else ''}"
                )
                hits = await self.rag.search(
                    self.client,
                    a["id"],
                    query,
                    RAG_K,
                    self.half_days(),
                    exclude=recent,
                    cur_day=self.day,
                    cur_hour=self.sim_hour(),
                    district=a["district"],
                    role=a["role"],
                    place=a["place"],
                )
            except Exception as e:
                print(f"[RAG] recherche impossible pour {a['name']} : {type(e).__name__} {e}", flush=True)
            a["recalled"] = [
                f"[{it.get('doc_id', 'MEM')}] {it['text']}  [score {sim:.2f}]"
                for _, sim, it in hits
            ]
            a["_last_rag_hits"] = [
                {
                    "doc_id": it.get("doc_id", "MEM"),
                    "layer": it.get("layer", "episodique"),
                    "source_type": it.get("source_type", "memoire_agent"),
                    "score": round(float(sim), 3),
                    "published_day": it.get("published_day", it.get("day", self.day)),
                }
                for _, sim, it in hits
            ]
            parts = ["Souvenirs récents :\n" + ("\n".join(recent) or "rien de particulier")]
            if hits:
                parts.append(
                    "Souvenirs rappelés (les plus utiles à ta situation) :\n"
                    + "\n".join(it["text"][:200] for _, _, it in hits)
                )
            mem = "\n".join(parts)

        user = (
            f"Jour {self.day}, il est {self.clock()} ({self.phase()}). Tu es à : {a['place']}. "
            f"{HEALTH_TXT.get(a['health'], '')}.\n"
            f"Autour de toi : {len(here)} personne(s), dont {sick_here} qui ont l'air malade(s). "
            f"En ville, on parle de {sick_known} malade(s) et {dead} mort(s).\n"
            f"{extra_situation}"
            f"{rumor}{official}\n"
            f"Ton métier t'appelle d'habitude à : {ROLE_PLACE[a['role']]}. "
            f"Ton camp actuel sur la fièvre : {NARRATIVE_LABELS.get(a['narrative'], a['narrative'])}.\n"
            f"Ce dont tu te souviens :\n{mem}\n\n"
            f"Lieux possibles : {', '.join(PLACES)}.\n"
            'Réponds avec un JSON strict : {"plan": ["<lieu>", "<lieu>"] (2 à 3 lieux dans l\'ordre), '
            '"say": "<phrase de 15 mots max à dire à quelqu\'un>", '
            '"belief": <0=n\'y croit pas, 1=doute, 2=y croit>, '
            '"narrative": "<deni | rumeur | sanitaire>" (deni=maladie bénigne/inventée, '
            'rumeur=eau du puits contaminée, sanitaire=contacts rapprochés)'
            f'{extra_json}, '
            '"reasoning": "<pourquoi tu fais ce choix en 1 phrase concrète>"}'
        )

        t0 = time.time()
        try:
            content, thinking, prompt_toks, comp_toks = await ask(self.client, a["brain"], system, user)
            latency = round(time.time() - t0, 2)
            used = prompt_toks + comp_toks
            self.tokens_prompt += prompt_toks
            self.tokens_completion += comp_toks
            self.tokens_by_model[a["brain"]] = self.tokens_by_model.get(a["brain"], 0) + used
            a["tokens_used"] += used
            self.llm_calls += 1
            self.llm_latency_sum += latency

            data, think2 = parse(content)
            thinking = thinking or think2
            if data is None:
                EVENT_BUS.emit_dlq(
                    reason="llm_malformed_json",
                    source_topic=TOPICS["llm"],
                    errors=["JSON illisible renvoyé par le LLM (résilience A4)"],
                    raw_event={
                        "name": a["name"],
                        "brain": a["brain"],
                        "model": model,
                        "raw_content": content[:500],
                    },
                    sim=self,
                    agent_id=a["id"],
                    sim_time=t_decision_start,
                )
                raise ValueError("JSON illisible")
            raw_plan = data.get("plan") or [data.get("place", "")]
            if isinstance(raw_plan, str):
                raw_plan = re.split(r"[,;>/]| puis ", raw_plan)
            plan = [match_place(p, "") for p in raw_plan][:4]
            if a["role"] == "soignante":
                plan = ["dispensaire" if p == "maison" else p for p in plan]
            plan = [p for p in plan if p] or [a["place"]]
            say = str(data.get("say", "")).strip()[:160]
            try:
                belief = max(0, min(2, int(data.get("belief", a["belief"]))))
            except (TypeError, ValueError):
                belief = a["belief"]
            narrative = match_narrative(data.get("narrative", a["narrative"]), a["narrative"])
            open_shop = parse_bool(data.get("open_shop"), a["shop_open"]) if a["role"] == "commerçant" else False
            keep_kids_home = parse_bool(data.get("keep_kids_home"), a["keep_kids_home"]) if a["role"] == "parent" else False
            reasoning = str(data.get("reasoning", "")).strip()
            if thinking:
                reasoning = (reasoning + "\n\n[réflexion] " + thinking[:600]).strip()

            sim_lag = round(max(0.0, self.t - t_decision_start), 2)
            self.decision_sim_lag_sum += sim_lag
            self.decision_applied_count += 1

            EVENT_BUS.emit(
                "llm",
                "llm_decision",
                a["id"],
                {
                    "name": a["name"],
                    "role": a["role"],
                    "district": a["district"],
                    "exec_mode": self.exec_mode,
                    "sim_lag_sec": sim_lag,
                    "brain": a["brain"],
                    "provider": cfg["provider"],
                    "model": model,
                    "place": a["place"],
                    "health": a["health"],
                    "latency_sec": latency,
                    "prompt_tokens": prompt_toks,
                    "completion_tokens": comp_toks,
                    "total_tokens": used,
                    "plan": plan,
                    "say": say,
                    "belief": belief,
                    "narrative": narrative,
                    "open_shop": open_shop if a["role"] == "commerçant" else None,
                    "cash_days": round(a["cash_days"], 2) if a["role"] == "commerçant" else None,
                    "keep_kids_home": keep_kids_home if a["role"] == "parent" else None,
                    "recalled_count": len(a.get("recalled", [])),
                    "rag_hits": a.get("_last_rag_hits", []),
                    "reasoning": reasoning,
                },
                sim=self,
                sim_time_emitted=t_decision_start,
            )
            tag_extra = ""
            if a["role"] == "commerçant":
                tag_extra = f" | boutique={'OUVERTE' if open_shop else 'FERMÉE'} ({a['cash_days']:.1f}j)"
            elif a["role"] == "parent":
                tag_extra = f" | enfants={'MAISON' if keep_kids_home else 'ÉCOLE'}"
            print(
                f"[{a['brain']:9}] {a['name']} ({a['role'][:4]}/{a['district']}) {latency:4.1f}s "
                f"({used} tok) [{narrative}] -> {' > '.join(plan)}{tag_extra} | {say}",
                flush=True,
            )
            return {
                "plan": plan,
                "say": say,
                "belief": belief,
                "narrative": narrative,
                "open_shop": open_shop,
                "keep_kids_home": keep_kids_home,
                "reasoning": f"[{a['brain']}/{model} · {narrative}] {reasoning}",
            }
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.llm_errors += 1
            err_msg = f"{type(e).__name__}: {e}"
            EVENT_BUS.emit(
                "llm",
                "llm_error",
                a["id"],
                {
                    "name": a["name"],
                    "role": a["role"],
                    "brain": a["brain"],
                    "provider": cfg["provider"],
                    "model": model,
                    "error": err_msg,
                },
                sim=self,
                sim_time_emitted=t_decision_start,
            )
            if not (isinstance(e, ValueError) and str(e) == "JSON illisible"):
                EVENT_BUS.emit_dlq(
                    reason="llm_api_error",
                    source_topic=TOPICS["llm"],
                    errors=[err_msg],
                    raw_event={
                        "name": a["name"],
                        "role": a["role"],
                        "brain": a["brain"],
                        "provider": cfg["provider"],
                        "model": model,
                    },
                    sim=self,
                    agent_id=a["id"],
                    sim_time=t_decision_start,
                )
            print(f"[ECHEC {a['brain']}] {a['name']} : {type(e).__name__} {e}", flush=True)
            return None

    def apply_decision(self, a, d):
        if a["health"] == "D":
            return
        plan = list(d["plan"])
        home = self.home_place(a)
        a["narrative"] = d["narrative"]
        a["belief"] = d["belief"]
        if d["narrative"] == "rumeur":
            a["rumor"] = True
        elif d["narrative"] == "sanitaire":
            a["rumor"] = False

        if a["role"] == "commerçant":
            a["shop_open"] = bool(d["open_shop"])
            if a["shop_open"]:
                if "marche" not in plan:
                    plan = ["marche"] + plan[:2]
            else:
                plan = [home, home]
        elif a["role"] == "parent":
            a["keep_kids_home"] = bool(d["keep_kids_home"])
            if all(p == home for p in plan) and a["health"] != "I" and d["belief"] < 2 and random.random() < 0.5:
                plan = [ROLE_PLACE[a["role"]], home]
        else:
            if all(p == home for p in plan) and a["health"] != "I" and d["belief"] < 2 and random.random() < 0.5:
                plan = [ROLE_PLACE[a["role"]], home]
                d["reasoning"] += " (sa routine l'appelle dehors)"

        a["plan"], a["plan_i"], a["llm_plan"] = plan, -1, True
        a["reasoning"] = d["reasoning"]
        if self.phase() != "nuit":
            self.next_step(a)
        a["intention"] = a["intention"] + " · plan : " + " > ".join(plan)
        text = d.get("say", "")
        if text:
            a["last_say"], a["last_say_t"] = text, self.t
            others = self.same_spot(a)
            if others:
                r = random.choice(others)
                self.deliver(a, r, text, True)
                self.remember(a, f"tu as dit à {r['name']} : « {text} »", 0.4)

    def inject_rumor(self, text=""):
        if text:
            self.rumor_text = text.strip().rstrip(".")
        pool = [a for a in self.living() if a["role"] != "soignante"]
        fresh_adults = [a for a in pool if not a["rumor"] and not a.get("no_llm", False)]
        fresh_any = [a for a in pool if not a["rumor"]]
        if len(fresh_adults) >= 2:
            chosen = random.sample(fresh_adults, k=2)
        elif len(fresh_any) >= 2:
            rest_fresh = [a for a in fresh_any if a not in fresh_adults]
            chosen = fresh_adults + random.sample(rest_fresh, k=min(2 - len(fresh_adults), len(rest_fresh)))
        elif fresh_any:
            rest = [a for a in pool if a not in fresh_any]
            chosen = fresh_any + random.sample(rest, k=min(2 - len(fresh_any), len(rest)))
        else:
            chosen = random.sample(pool, k=min(2, len(pool)))
        for a in chosen:
            a["rumor"] = True
            a["belief"] = max(a["belief"], 1)
            a["narrative"] = "rumeur"
            if not a.get("no_llm", False):
                a["trigger"] = True
                a["last_think"] = -999.0  # réaction LLM immédiate sans attendre THINK_MIN_SEC
            self.remember(a, f"a entendu dire que {self.rumor_text}", 0.9)
            line = f"On dit que {self.rumor_text} !"
            others = self.same_spot(a)
            if others:
                self.deliver(a, random.choice(others), line, False)
            else:
                self.out_msgs.append({"from": a["id"], "to": a["id"], "text": line, "rumor": True})
            print(f"[RUMEUR] injectée chez {a['name']} ({a['district']}) : {self.rumor_text}", flush=True)
        self.event_seq += 1
        self.last_event = {
            "seq": self.event_seq,
            "type": "rumor_injected",
            "day": self.day,
            "clock": self.clock(),
            "text": self.rumor_text,
            "targets": [a["id"] for a in chosen],
            "target_names": [a["name"] for a in chosen],
        }
        if self.exec_mode == "sync":
            self.sync_force = True
        EVENT_BUS.emit(
            "dialogues",
            "rumor_injected",
            None,
            {"rumor_text": self.rumor_text, "targets": [a["id"] for a in chosen]},
            sim=self,
        )

    def official_message(self, text=""):
        self.official = (
            text or "la fièvre grise passe par les contacts rapprochés, pas par l'eau du puits ; isolez-vous si vous êtes fiévreux"
        ).strip()
        convinced_names = []
        for a in self.living():
            self.remember(a, f"le dispensaire annonce : « {self.official} »", 0.9)
            if self.baseline and random.random() < a["trust_dispensary"]:
                a["belief"] = min(2, a["belief"] + 1)
                a["narrative"] = "sanitaire"
                a["rumor"] = False
                convinced_names.append(a["name"])
            elif not a.get("no_llm", False):
                a["trigger"] = True
                a["last_think"] = -999.0  # réaction LLM immédiate sans attendre THINK_MIN_SEC
        soignantes = [a for a in self.living() if a["role"] == "soignante"]
        for s_ag in soignantes:
            s_ag["narrative"] = "sanitaire"
            s_ag["rumor"] = False
            announce_line = f"Annonce officielle : {self.official}"
            others = self.same_spot(s_ag)
            if others:
                self.deliver(s_ag, random.choice(others), announce_line, False)
            else:
                self.out_msgs.append({"from": s_ag["id"], "to": s_ag["id"], "text": announce_line, "rumor": False})
        self.event_seq += 1
        self.last_event = {
            "seq": self.event_seq,
            "type": "official_announced",
            "day": self.day,
            "clock": self.clock(),
            "text": self.official,
            "targets": [a["id"] for a in soignantes],
            "target_names": convinced_names if self.baseline else [a["name"] for a in soignantes],
        }
        if self.exec_mode == "sync":
            self.sync_force = True
        EVENT_BUS.emit(
            "dialogues",
            "official_announced",
            None,
            {"text": self.official},
            sim=self,
        )
        print(f"[OFFICIEL] {self.official}", flush=True)

    def set_merchant_aid(self, enabled: bool):
        self.merchant_aid = bool(enabled)
        msg = (
            "le conseil municipal verse une aide financière aux commerçants qui ferment leur étal"
            if self.merchant_aid
            else "le conseil municipal supprime l'aide financière aux commerçants"
        )
        merchants = []
        for a in self.living():
            if a["role"] == "commerçant":
                merchants.append(a)
                self.remember(a, msg, 1.0)
                if not a.get("no_llm", False):
                    a["trigger"] = True
                    a["last_think"] = -999.0
        self.event_seq += 1
        self.last_event = {
            "seq": self.event_seq,
            "type": "merchant_aid_changed",
            "day": self.day,
            "clock": self.clock(),
            "text": msg,
            "targets": [a["id"] for a in merchants],
            "target_names": [a["name"] for a in merchants],
        }
        if self.exec_mode == "sync":
            self.sync_force = True
        EVENT_BUS.emit(
            "dialogues",
            "merchant_aid_changed",
            None,
            {"merchant_aid": self.merchant_aid, "text": msg},
            sim=self,
        )
        print(f"[CONSEIL] Aide commerçants = {self.merchant_aid}", flush=True)

    def indicators(self) -> dict:
        living = self.living()
        n_liv = len(living) or 1
        adults = [a for a in living if a["role"] != "enfant"]
        n_ad = len(adults) or 1
        kids = [a for a in living if a["role"] == "enfant"]
        at_home = sum(
            1 for a in living
            if a["place"] == "maison" or (a["place"] == "dispensaire" and a["role"] == "soignante")
        )
        rumor_n = sum(1 for a in living if a["rumor"])
        belief_counts = Counter(a["belief"] for a in adults)
        top_belief_n = max(belief_counts.values()) if belief_counts else 0

        narr_counts = {k: 0 for k in NARRATIVES}
        for a in adults:
            narr_counts[a.get("narrative", "deni")] = narr_counts.get(a.get("narrative", "deni"), 0) + 1
        dom_narr = max(narr_counts, key=narr_counts.get)
        narr_consensus = round(narr_counts[dom_narr] / n_ad, 3)

        entropy = 0.0
        for c in narr_counts.values():
            if c > 0:
                p = c / n_ad
                entropy -= p * math.log2(p)
        narr_entropy = round(entropy / math.log2(len(NARRATIVES)), 3)

        nord_ad = [a for a in adults if a["district"] == "nord"]
        sud_ad = [a for a in adults if a["district"] == "sud"]
        nord_san = round(sum(1 for a in nord_ad if a["narrative"] == "sanitaire") / len(nord_ad), 3) if nord_ad else 0.0
        sud_san = round(sum(1 for a in sud_ad if a["narrative"] == "sanitaire") / len(sud_ad), 3) if sud_ad else 0.0

        merchants = [a for a in living if a["role"] == "commerçant"]
        merchants_open = sum(1 for a in merchants if a.get("shop_open", False))
        kids_home = sum(1 for k in kids if k["place"] == "maison")

        return {
            "confinement_rate": round(at_home / n_liv, 3),
            "rumor_rate": round(rumor_n / n_liv, 3),
            "belief_consensus": round(top_belief_n / n_ad, 3),
            "dominant_narrative": dom_narr,
            "narrative_consensus": narr_consensus,
            "narrative_entropy": narr_entropy,
            "narrative_counts": narr_counts,
            "nord_sanitaire_rate": nord_san,
            "sud_sanitaire_rate": sud_san,
            "commercant_open_rate": round(merchants_open / len(merchants), 3) if merchants else 0.0,
            "kids_home_rate": round(kids_home / len(kids), 3) if kids else 0.0,
            "merchant_aid": self.merchant_aid,
            "exec_mode": self.exec_mode,
            "sync_rounds": self.sync_rounds,
            "sync_wait_total_sec": round(self.sync_wait_total_sec, 2),
            "avg_decision_sim_lag_sec": round(self.decision_sim_lag_sum / self.decision_applied_count, 2) if self.decision_applied_count else 0.0,
            "llm_calls": self.llm_calls,
            "llm_errors": self.llm_errors,
            "temporal_violations": self.rag.stats.get("temporal_violations", 0) if self.rag else 0,
            "rag_corpus_hits": self.rag.stats.get("corpus_hits", 0) if self.rag else 0,
            "dlq_events": EVENT_BUS.stats["dlq"],
            "schema_violations": EVENT_BUS.stats["schema_violations"],
            "avg_llm_latency_sec": round(self.llm_latency_sum / self.llm_calls, 2) if self.llm_calls else 0.0,
        }

    def step(self):
        dt = TICK_SEC * self.speed
        self.t += dt
        self.tick += 1
        dt_days = dt / DAY_SEC
        self.move_all()
        self.update_economy(dt_days)
        self.disease(dt_days)
        self.reference_curve(dt_days)
        self.chatter(dt)
        self.schedule_thinking()

        if KAFKA_METRICS_EVERY > 0 and self.tick % KAFKA_METRICS_EVERY == 0:
            counts = {k: sum(1 for a in self.agents if a["health"] == k) for k in "SEIRD"}
            at_home = sum(
                1 for a in self.living()
                if a["place"] == "maison" or (a["place"] == "dispensaire" and a["role"] == "soignante")
            )
            embed_toks = int(self.rag.stats.get("tokens_embed", 0)) if self.rag else 0
            EVENT_BUS.emit(
                "metriques",
                "tick_metrics",
                None,
                {
                    "seird": counts,
                    "at_home": at_home,
                    "ref_seird": {k: round(v, 3) for k, v in self.ref.items()},
                    "indicators": self.indicators(),
                    "messages_total": self.msg_total,
                    "tokens_total": self.tokens_prompt + self.tokens_completion + embed_toks,
                    "tokens_by_model": dict(self.tokens_by_model),
                },
                sim=self,
            )

    def stop(self):
        for t in list(self.tasks):
            t.cancel()

    def snapshot(self, partial: bool = False):
        out = []
        for a in self.agents:
            c = {
                k: a[k]
                for k in (
                    "id", "name", "role", "district", "trust_dispensary", "place", "health",
                    "rumor", "narrative", "shop_open", "cash_days", "keep_kids_home",
                    "intention", "reasoning", "memory", "recalled", "thinking",
                    "house", "home_label", "parent_id", "brain", "tokens_used",
                )
            }
            c["belief"] = BELIEFS[a["belief"]]
            c["plan"] = a["plan"][max(0, a["plan_i"]):] if a["plan"] else []
            out.append(c)
        msgs, self.out_msgs = self.out_msgs, []
        embed_toks = int(self.rag.stats.get("tokens_embed", 0)) if self.rag else 0
        total_toks = self.tokens_prompt + self.tokens_completion + embed_toks
        return {
            "type": "state",
            "partial": partial,
            "schema_version": SCHEMA_VERSION,
            "run_id": self.run_id,
            "mode": self.mode,
            "exec_mode": self.exec_mode,
            "sync_waiting": self.sync_waiting,
            "sync_done": self.sync_done,
            "sync_total": self.sync_total,
            "baseline": self.baseline,
            "merchant_aid": self.merchant_aid,
            "seed": self.seed,
            "day": self.day,
            "phase": self.phase(),
            "clock": self.clock(),
            "tick": self.tick,
            "messages_total": self.msg_total,
            "thinking": sum(self.inflight.values()),
            "tokens_total": total_toks,
            "tokens": {
                "total": total_toks,
                "prompt": self.tokens_prompt,
                "completion": self.tokens_completion,
                "embed": embed_toks,
                "by_model": dict(self.tokens_by_model),
            },
            "indicators": self.indicators(),
            "kafka": {
                "connected": EVENT_BUS.connected,
                "sent": EVENT_BUS.stats["sent"],
                "errors": EVENT_BUS.stats["errors"],
                "dlq": EVENT_BUS.stats["dlq"],
                "schema_violations": EVENT_BUS.stats["schema_violations"],
            },
            "households": self.households,
            "last_event": self.last_event,
            "agents": out,
            "messages": msgs,
            "ref": {k: round(v, 3) for k, v in self.ref.items()},
        }


async def check_providers():
    if BASELINE_NO_LLM:
        print("[BASELINE] BASELINE_NO_LLM=1 : APIs désactivées (0 appel, 0 token).", flush=True)
        return
    for name, cfg in BRAINS.items():
        p = PROVIDERS.get(cfg["provider"], {})
        ok = bool(p.get("key")) and "COLLE_TA_CLE" not in p.get("key", "")
        statut = "OK" if ok else "CLÉ MANQUANTE !"
        print(f"[API] cerveau={name:9} -> {cfg['provider']:6} ({cfg['model']}) : {statut}", flush=True)


@asynccontextmanager
async def lifespan(app):
    global HISTORY_STORE, SQLITE_SINK
    HISTORY_STORE = HistoryStore()
    await EVENT_BUS.start()
    if KAFKA_ON:
        SQLITE_SINK = KafkaSQLiteSink(HISTORY_STORE, KAFKA_BOOTSTRAP, list(TOPICS.values()))
        await SQLITE_SINK.start()
    await check_providers()
    try:
        yield
    finally:
        if SQLITE_SINK:
            await SQLITE_SINK.stop()
        await EVENT_BUS.stop()
        if HISTORY_STORE:
            HISTORY_STORE.close()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "schema_version": SCHEMA_VERSION,
        "kafka": EVENT_BUS.stats,
        "topics": TOPICS,
        "sqlite": {
            "db": str(HISTORY_STORE.db_path) if HISTORY_STORE else "",
            "ingested": SQLITE_SINK.ingested if SQLITE_SINK else 0,
            "sink_errors": SQLITE_SINK.errors if SQLITE_SINK else 0,
            "runs_count": len(HISTORY_STORE.list_runs(limit=100)) if HISTORY_STORE else 0,
        },
    }


@app.get("/runs")
async def get_runs(replayable: bool = False, limit: int = 30):
    """Liste les runs historisés dans SQLite (F3/E3)."""
    if not HISTORY_STORE:
        return {"runs": []}
    return {"runs": HISTORY_STORE.list_runs(only_replayable=replayable, limit=limit)}


@app.get("/runs/compare")
async def compare_runs(limit: int = 20):
    """Comparaison SQL multi-runs (F5)."""
    if not HISTORY_STORE:
        return {"runs": []}
    return {"runs": HISTORY_STORE.compare_runs(limit=limit)}


@app.get("/runs/{run_id}/trace")
async def trace_run(
    run_id: str,
    tick_from: int = 0,
    tick_to: int = 10**9,
    event_type: str = "",
    agent_id: int | None = None,
    limit: int = 100,
):
    """Traçabilité F6 : remonte d'un run/tick aux événements bruts Kafka stockés en SQLite."""
    if not HISTORY_STORE:
        return {"run_id": run_id, "events": []}
    return {
        "run_id": run_id,
        "events": HISTORY_STORE.trace_events(
            run_id=run_id,
            tick_from=tick_from,
            tick_to=tick_to,
            event_type=event_type,
            agent_id=agent_id,
            limit=limit,
        ),
    }


@app.post("/test/dlq")
async def test_dlq():
    """Preuve F4 : injecte un événement volontairement invalide pour vérifier le routage vers fievre.dlq."""
    ok = EVENT_BUS.emit(
        "epidemio",
        "health_transition",
        999,
        {"name": "TestInvalide", "role": "ouvrier", "from": "S", "to": "ZOMBIE"},
        sim=None,
    )
    return {
        "routed_to_business_topic": ok,
        "routed_to_dlq": not ok,
        "dlq_topic": TOPICS["dlq"],
        "dlq_total": EVENT_BUS.stats["dlq"],
        "schema_violations": EVENT_BUS.stats["schema_violations"],
    }


@app.websocket("/ws")
async def ws(websocket: WebSocket):
    await websocket.accept()
    flags = {
        "paused": False,
        "restart": False,
        "speed": 1.0,
        "baseline": BASELINE_NO_LLM,
        "exec_mode": EXEC_MODE,
        "merchant_aid": MERCHANT_AID_INIT,
        "seed": SEED,
        "replay": False,
        "replay_req": None,
        "replay_stop": False,
        "list_runs": False,
        "cmds": [],
    }

    async def reader():
        try:
            while True:
                msg = json.loads(await websocket.receive_text())
                c = msg.get("cmd")
                if c == "pause":
                    flags["paused"] = bool(msg.get("value"))
                elif c == "restart":
                    if "baseline" in msg:
                        flags["baseline"] = bool(msg["baseline"])
                    if "exec_mode" in msg and str(msg["exec_mode"]).strip().lower() in ("sync", "async"):
                        flags["exec_mode"] = str(msg["exec_mode"]).strip().lower()
                    if "seed" in msg:
                        flags["seed"] = int(msg["seed"])
                    if "merchant_aid" in msg:
                        flags["merchant_aid"] = bool(msg["merchant_aid"])
                    flags["restart"] = True
                elif c == "set_baseline":
                    flags["baseline"] = bool(msg.get("value"))
                    flags["replay"] = False
                    flags["restart"] = True
                elif c == "set_exec_mode":
                    val = str(msg.get("value", "async")).strip().lower()
                    if val in ("sync", "async"):
                        flags["exec_mode"] = val
                        flags["replay"] = False
                        flags["restart"] = True
                elif c == "list_runs":
                    flags["list_runs"] = True
                elif c == "start_replay":
                    flags["replay_req"] = str(msg.get("run_id", "")).strip()
                elif c == "stop_replay":
                    flags["replay_stop"] = True
                elif c == "merchant_aid":
                    flags["merchant_aid"] = bool(msg.get("value"))
                    flags["cmds"].append(msg)
                elif c == "speed":
                    flags["speed"] = max(0.25, min(8.0, float(msg.get("value", 1))))
                elif c in ("inject_rumor", "official"):
                    flags["cmds"].append(msg)
        except Exception:
            pass

    task = asyncio.create_task(reader())
    sim = None
    replay_run_id = ""
    replay_ticks: list[int] = []
    replay_idx = 0
    try:
        async with httpx.AsyncClient() as client:
            sim = Sim(
                client,
                baseline=flags["baseline"],
                seed=flags["seed"],
                merchant_aid=flags["merchant_aid"],
                exec_mode=flags["exec_mode"],
            )
            init_snap = sim.snapshot()
            if HISTORY_STORE:
                HISTORY_STORE.save_snapshot(init_snap)
            await websocket.send_json(init_snap)
            last_log = time.monotonic()
            while not task.done():
                t0 = time.monotonic()

                if flags["list_runs"]:
                    flags["list_runs"] = False
                    runs_list = HISTORY_STORE.list_runs(only_replayable=True, limit=25) if HISTORY_STORE else []
                    await websocket.send_json({"type": "runs_list", "runs": runs_list})

                if flags["replay_stop"]:
                    flags["replay_stop"] = False
                    flags["replay"] = False
                    flags["restart"] = True

                if flags["replay_req"] is not None:
                    req_id = flags["replay_req"]
                    flags["replay_req"] = None
                    if HISTORY_STORE:
                        rid = req_id or HISTORY_STORE.latest_replayable_run_id() or ""
                        ticks = HISTORY_STORE.get_replay_ticks(rid) if rid else []
                        if rid and ticks:
                            if sim:
                                sim.stop()
                            replay_run_id = rid
                            replay_ticks = ticks
                            replay_idx = 0
                            flags["replay"] = True
                            flags["paused"] = False
                            print(f"[REPLAY] Démarrage rejeu sans LLM : run_id={rid} ({len(ticks)} ticks)", flush=True)
                        else:
                            print("[REPLAY] Aucun run rejouable disponible en SQLite pour l'instant", flush=True)

                if flags["replay"]:
                    if flags["restart"]:
                        flags["restart"] = False
                        replay_idx = 0
                    if not flags["paused"] and replay_idx < len(replay_ticks) and HISTORY_STORE:
                        snap = HISTORY_STORE.get_snapshot(replay_run_id, replay_ticks[replay_idx])
                        if snap:
                            snap["replay"] = True
                            snap["replay_run_id"] = replay_run_id
                            snap["replay_index"] = replay_idx + 1
                            snap["replay_total"] = len(replay_ticks)
                            snap["mode"] = "replay"
                            snap["thinking"] = 0
                            snap["sync_waiting"] = False
                            if replay_idx == 0:
                                snap["tick"] = 0
                            await websocket.send_json(snap)
                        replay_idx += 1
                    step_wait = TICK_SEC / max(0.25, flags["speed"])
                    await asyncio.sleep(max(0.05, step_wait - (time.monotonic() - t0)))
                    continue

                if flags["restart"]:
                    sim.stop()
                    sim = Sim(
                        client,
                        baseline=flags["baseline"],
                        seed=flags["seed"],
                        merchant_aid=flags["merchant_aid"],
                        exec_mode=flags["exec_mode"],
                    )
                    flags["restart"] = False
                    init_snap = sim.snapshot()
                    if HISTORY_STORE:
                        HISTORY_STORE.save_snapshot(init_snap)
                    await websocket.send_json(init_snap)
                    continue
                for c in flags["cmds"]:
                    if c["cmd"] == "inject_rumor":
                        sim.inject_rumor(str(c.get("text", "")))
                    elif c["cmd"] == "merchant_aid":
                        sim.set_merchant_aid(bool(c.get("value")))
                    else:
                        sim.official_message(str(c.get("text", "")))
                flags["cmds"].clear()
                sim.speed = flags["speed"]
                was_sync_waiting = sim.sync_waiting
                if not flags["paused"] and not sim.sync_waiting:
                    sim.step()
                snap = sim.snapshot(partial=was_sync_waiting)
                if HISTORY_STORE and not was_sync_waiting and not flags["paused"]:
                    HISTORY_STORE.save_snapshot(snap)
                await websocket.send_json(snap)
                if time.monotonic() - last_log > 10:
                    last_log = time.monotonic()
                    h = {k: sum(1 for a in sim.agents if a["health"] == k) for k in "SEIRD"}
                    ind = snap["indicators"]
                    print(
                        f"=== [{sim.mode.upper()}/{sim.exec_mode.upper():5}] J{sim.day} {sim.clock()} {sim.phase():10} | {h} | "
                        f"récit={ind['dominant_narrative']}({int(ind['narrative_consensus']*100)}%) | "
                        f"étals={int(ind['commercant_open_rate']*100)}% | lag={ind['avg_decision_sim_lag_sec']}s | "
                        f"tokens={snap['tokens_total']} | kafka={EVENT_BUS.stats['sent']}",
                        flush=True,
                    )
                await asyncio.sleep(max(0.0, TICK_SEC - (time.monotonic() - t0)))
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        if sim:
            sim.stop()
        task.cancel()