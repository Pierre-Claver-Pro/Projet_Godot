"""Couche de persistance analytique SQLite pour Fièvre Grise (data/corvale_history.db).

Répond directement aux exigences du cahier des charges :
- F3 : séparation des stockages (Kafka flux, RAM état courant, SQLite historique analytique, JSON/BM25 RAG)
- F5 : requêtes comparatives multi-runs (Baseline vs Multi-LLM vs Sync/Async vs Aide commerçants)
- F6 : traçabilité d'un indicateur jusqu'aux événements bruts
- F2 : table dédiée `rag_retrievals` pour auditer la pertinence des sources retrouvées
- E3 : table `snapshots` (compressés zlib) pour rejouer un run à l'identique dans Godot sans appel LLM
"""
import json
import sqlite3
import threading
import zlib
from pathlib import Path
from typing import Any


def _resolve_db_path() -> Path:
    candidates = [
        Path("/app/data"),
        Path(__file__).resolve().parent.parent / "data",
        Path.cwd() / "data",
    ]
    for p in candidates:
        if p.exists():
            return p / "corvale_history.db"
    d = candidates[1]
    d.mkdir(parents=True, exist_ok=True)
    return d / "corvale_history.db"


SCHEMA_SQL = """
PRAGMA journal_mode=DELETE;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=15000;

CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    mode TEXT,
    exec_mode TEXT,
    seed INTEGER,
    merchant_aid INTEGER DEFAULT 0,
    schema_version TEXT,
    started_at TEXT,
    last_tick INTEGER DEFAULT 0,
    last_day INTEGER DEFAULT 1,
    total_events INTEGER DEFAULT 0,
    total_tokens INTEGER DEFAULT 0,
    llm_calls INTEGER DEFAULT 0,
    llm_errors INTEGER DEFAULT 0,
    dlq_events INTEGER DEFAULT 0,
    peak_infected INTEGER DEFAULT 0,
    final_dead INTEGER DEFAULT 0,
    dominant_narrative TEXT DEFAULT 'deni'
);

CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    kafka_partition INTEGER,
    kafka_offset INTEGER,
    event_type TEXT NOT NULL,
    schema_version TEXT,
    ts_utc TEXT,
    sim_time_emitted REAL,
    sim_time_processed REAL,
    tick INTEGER,
    day INTEGER,
    phase TEXT,
    clock TEXT,
    agent_id INTEGER,
    payload_json TEXT,
    UNIQUE(topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_events_run_tick ON events(run_id, tick);
CREATE INDEX IF NOT EXISTS idx_events_run_type ON events(run_id, event_type);

CREATE TABLE IF NOT EXISTS tick_metrics (
    run_id TEXT NOT NULL,
    tick INTEGER NOT NULL,
    day INTEGER,
    phase TEXT,
    clock TEXT,
    s_count INTEGER,
    e_count INTEGER,
    i_count INTEGER,
    r_count INTEGER,
    d_count INTEGER,
    at_home INTEGER,
    ref_i REAL,
    confinement_rate REAL,
    rumor_rate REAL,
    dominant_narrative TEXT,
    narrative_consensus REAL,
    narrative_entropy REAL,
    nord_sanitaire_rate REAL,
    sud_sanitaire_rate REAL,
    commercant_open_rate REAL,
    kids_home_rate REAL,
    avg_decision_sim_lag_sec REAL,
    messages_total INTEGER,
    tokens_total INTEGER,
    PRIMARY KEY(run_id, tick)
);

CREATE TABLE IF NOT EXISTS llm_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    tick INTEGER,
    day INTEGER,
    sim_time_emitted REAL,
    sim_time_processed REAL,
    sim_lag_sec REAL,
    agent_id INTEGER,
    name TEXT,
    role TEXT,
    district TEXT,
    brain TEXT,
    provider TEXT,
    model TEXT,
    latency_sec REAL,
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    total_tokens INTEGER,
    narrative TEXT,
    belief INTEGER,
    open_shop INTEGER,
    keep_kids_home INTEGER,
    plan_json TEXT,
    say TEXT,
    reasoning TEXT,
    rag_hits_json TEXT,
    kafka_partition INTEGER,
    kafka_offset INTEGER,
    UNIQUE(run_id, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_llm_run_brain ON llm_decisions(run_id, brain);

CREATE TABLE IF NOT EXISTS rag_retrievals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    tick INTEGER,
    day INTEGER,
    agent_id INTEGER,
    role TEXT,
    district TEXT,
    doc_id TEXT,
    layer TEXT,
    source_type TEXT,
    score REAL,
    published_day INTEGER,
    kafka_offset INTEGER,
    hit_idx INTEGER,
    UNIQUE(run_id, kafka_offset, hit_idx)
);

CREATE INDEX IF NOT EXISTS idx_rag_run_doc ON rag_retrievals(run_id, doc_id);

CREATE TABLE IF NOT EXISTS snapshots (
    run_id TEXT NOT NULL,
    tick INTEGER NOT NULL,
    day INTEGER,
    phase TEXT,
    clock TEXT,
    state_zlib BLOB NOT NULL,
    PRIMARY KEY(run_id, tick)
);
"""


class HistoryStore:
    """Accès thread-safe à `data/corvale_history.db` (écriture Kafka/snapshots + lecture F5/F6/E3)."""

    def __init__(self, db_path: Path | None = None):
        self.db_path = db_path or _resolve_db_path()
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(str(self.db_path), timeout=30.0, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        with self._lock:
            self.conn.executescript(SCHEMA_SQL)
            self.conn.commit()
        print(f"[SQLITE] Base analytique prête : {self.db_path}", flush=True)

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def ensure_run(
        self,
        run_id: str,
        mode: str = "llm",
        exec_mode: str = "async",
        seed: int = 42,
        merchant_aid: bool = False,
        schema_version: str = "1.1",
        started_at: str = "",
    ) -> None:
        if not run_id or run_id == "unknown":
            return
        with self._lock:
            self.conn.execute(
                """
                INSERT OR IGNORE INTO runs(run_id, mode, exec_mode, seed, merchant_aid, schema_version, started_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (run_id, mode, exec_mode, int(seed), int(bool(merchant_aid)), schema_version, started_at),
            )
            self.conn.commit()

    def save_snapshot(self, snap: dict[str, Any]) -> None:
        """Sauvegarde un snapshot d'état compressé pour le mode Rejeu sans appel LLM (E3)."""
        run_id = str(snap.get("run_id", ""))
        if not run_id or run_id == "unknown":
            return
        tick = int(snap.get("tick", 0))
        day = int(snap.get("day", 1))
        phase = str(snap.get("phase", "matin"))
        clock = str(snap.get("clock", "06:00"))
        ind = snap.get("indicators") or {}
        agents = snap.get("agents") or []
        inf_now = sum(1 for a in agents if a.get("health") == "I")
        dead_now = sum(1 for a in agents if a.get("health") == "D")
        raw = json.dumps(snap, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        blob = zlib.compress(raw, level=5)

        with self._lock:
            self.conn.execute(
                """
                INSERT OR IGNORE INTO runs(run_id, mode, exec_mode, seed, merchant_aid, schema_version, started_at)
                VALUES (?, ?, ?, ?, ?, ?, datetime('now'))
                """,
                (
                    run_id,
                    str(snap.get("mode", "llm")),
                    str(snap.get("exec_mode", "async")),
                    int(snap.get("seed", 42)),
                    int(bool(snap.get("merchant_aid", False))),
                    str(snap.get("schema_version", "1.1")),
                ),
            )
            self.conn.execute(
                """
                INSERT OR REPLACE INTO snapshots(run_id, tick, day, phase, clock, state_zlib)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (run_id, tick, day, phase, clock, blob),
            )
            self.conn.execute(
                """
                UPDATE runs
                SET last_tick = MAX(last_tick, ?),
                    last_day = MAX(last_day, ?),
                    total_tokens = MAX(total_tokens, ?),
                    llm_calls = MAX(llm_calls, ?),
                    llm_errors = MAX(llm_errors, ?),
                    dlq_events = MAX(dlq_events, ?),
                    peak_infected = MAX(peak_infected, ?),
                    final_dead = ?,
                    dominant_narrative = ?
                WHERE run_id = ?
                """,
                (
                    tick,
                    day,
                    int(snap.get("tokens_total", 0)),
                    int(ind.get("llm_calls", 0)),
                    int(ind.get("llm_errors", 0)),
                    int(ind.get("dlq_events", 0)),
                    inf_now,
                    dead_now,
                    str(ind.get("dominant_narrative", "deni")),
                    run_id,
                ),
            )
            self.conn.commit()

    def ingest_kafka_record(
        self,
        topic: str,
        partition: int,
        offset: int,
        record: dict[str, Any],
    ) -> bool:
        """Ingère un message Kafka (métier ou DLQ) dans SQLite avec déduplication (topic, partition, offset)."""
        is_dlq = topic.endswith(".dlq")
        run_id = str(record.get("run_id") or "unknown")
        event_type = str(record.get("reason" if is_dlq else "event_type") or "unknown")
        payload = record if is_dlq else (record.get("payload") or {})
        sim_t_emit = float(record.get("sim_time_emitted", record.get("sim_time", 0.0)) or 0.0)
        sim_t_proc = float(record.get("sim_time_processed", sim_t_emit) or 0.0)
        tick = int(record.get("tick", 0) or 0)
        day = int(record.get("day", 1) or 1)
        phase = str(record.get("phase", "matin") or "matin")
        clock = str(record.get("clock", "06:00") or "06:00")
        agent_id = record.get("agent_id")
        if agent_id is not None:
            try:
                agent_id = int(agent_id)
            except (TypeError, ValueError):
                agent_id = None

        with self._lock:
            cur = self.conn.execute(
                """
                INSERT OR IGNORE INTO events(
                    run_id, topic, kafka_partition, kafka_offset, event_type, schema_version,
                    ts_utc, sim_time_emitted, sim_time_processed, tick, day, phase, clock,
                    agent_id, payload_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    topic,
                    int(partition),
                    int(offset),
                    event_type,
                    str(record.get("schema_version", "1.0")),
                    str(record.get("ts_utc", record.get("dlq_ts_utc", ""))),
                    sim_t_emit,
                    sim_t_proc,
                    tick,
                    day,
                    phase,
                    clock,
                    agent_id,
                    json.dumps(payload, ensure_ascii=False),
                ),
            )
            if cur.rowcount == 0:
                return False  # déjà ingéré

            if run_id != "unknown":
                self.conn.execute(
                    """
                    INSERT OR IGNORE INTO runs(run_id, mode, exec_mode, seed, merchant_aid, schema_version, started_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        str(record.get("mode", "llm")),
                        str(record.get("exec_mode", "async")),
                        int(record.get("seed", 42) or 42),
                        int(bool(payload.get("merchant_aid", False))) if isinstance(payload, dict) else 0,
                        str(record.get("schema_version", "1.0")),
                        str(record.get("ts_utc", record.get("dlq_ts_utc", ""))),
                    ),
                )
                self.conn.execute(
                    """
                    UPDATE runs
                    SET total_events = total_events + 1,
                        dlq_events = dlq_events + ?,
                        last_tick = MAX(last_tick, ?),
                        last_day = MAX(last_day, ?)
                    WHERE run_id = ?
                    """,
                    (1 if is_dlq else 0, tick, day, run_id),
                )

            if not is_dlq and isinstance(payload, dict):
                if event_type == "tick_metrics":
                    seird = payload.get("seird") or {}
                    ref = payload.get("ref_seird") or {}
                    ind = payload.get("indicators") or {}
                    i_cnt = int(seird.get("I", 0))
                    d_cnt = int(seird.get("D", 0))
                    toks = int(payload.get("tokens_total", 0))
                    self.conn.execute(
                        """
                        INSERT OR REPLACE INTO tick_metrics(
                            run_id, tick, day, phase, clock,
                            s_count, e_count, i_count, r_count, d_count, at_home, ref_i,
                            confinement_rate, rumor_rate, dominant_narrative, narrative_consensus,
                            narrative_entropy, nord_sanitaire_rate, sud_sanitaire_rate,
                            commercant_open_rate, kids_home_rate, avg_decision_sim_lag_sec,
                            messages_total, tokens_total
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id, tick, day, phase, clock,
                            int(seird.get("S", 0)), int(seird.get("E", 0)), i_cnt,
                            int(seird.get("R", 0)), d_cnt, int(payload.get("at_home", 0)),
                            float(ref.get("I", 0.0)),
                            float(ind.get("confinement_rate", 0.0)),
                            float(ind.get("rumor_rate", 0.0)),
                            str(ind.get("dominant_narrative", "deni")),
                            float(ind.get("narrative_consensus", 0.0)),
                            float(ind.get("narrative_entropy", 0.0)),
                            float(ind.get("nord_sanitaire_rate", 0.0)),
                            float(ind.get("sud_sanitaire_rate", 0.0)),
                            float(ind.get("commercant_open_rate", 0.0)),
                            float(ind.get("kids_home_rate", 0.0)),
                            float(ind.get("avg_decision_sim_lag_sec", 0.0)),
                            int(payload.get("messages_total", 0)),
                            toks,
                        ),
                    )
                    self.conn.execute(
                        """
                        UPDATE runs
                        SET total_tokens = MAX(total_tokens, ?),
                            llm_calls = MAX(llm_calls, ?),
                            llm_errors = MAX(llm_errors, ?),
                            peak_infected = MAX(peak_infected, ?),
                            final_dead = ?,
                            dominant_narrative = ?
                        WHERE run_id = ?
                        """,
                        (
                            toks,
                            int(ind.get("llm_calls", 0)),
                            int(ind.get("llm_errors", 0)),
                            i_cnt,
                            d_cnt,
                            str(ind.get("dominant_narrative", "deni")),
                            run_id,
                        ),
                    )
                elif event_type == "llm_decision":
                    rag_hits = payload.get("rag_hits") or []
                    self.conn.execute(
                        """
                        INSERT OR IGNORE INTO llm_decisions(
                            run_id, tick, day, sim_time_emitted, sim_time_processed, sim_lag_sec,
                            agent_id, name, role, district, brain, provider, model, latency_sec,
                            prompt_tokens, completion_tokens, total_tokens, narrative, belief,
                            open_shop, keep_kids_home, plan_json, say, reasoning, rag_hits_json,
                            kafka_partition, kafka_offset
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id, tick, day, sim_t_emit, sim_t_proc,
                            float(payload.get("sim_lag_sec", max(0.0, sim_t_proc - sim_t_emit))),
                            agent_id,
                            str(payload.get("name", "")),
                            str(payload.get("role", "")),
                            str(payload.get("district", "")),
                            str(payload.get("brain", "")),
                            str(payload.get("provider", "")),
                            str(payload.get("model", "")),
                            float(payload.get("latency_sec", 0.0)),
                            int(payload.get("prompt_tokens", 0)),
                            int(payload.get("completion_tokens", 0)),
                            int(payload.get("total_tokens", 0)),
                            str(payload.get("narrative", "deni")),
                            int(payload.get("belief", 0)),
                            None if payload.get("open_shop") is None else int(bool(payload.get("open_shop"))),
                            None if payload.get("keep_kids_home") is None else int(bool(payload.get("keep_kids_home"))),
                            json.dumps(payload.get("plan", []), ensure_ascii=False),
                            str(payload.get("say", "")),
                            str(payload.get("reasoning", "")),
                            json.dumps(rag_hits, ensure_ascii=False),
                            int(partition),
                            int(offset),
                        ),
                    )
                    for idx, hit in enumerate(rag_hits):
                        if not isinstance(hit, dict):
                            continue
                        self.conn.execute(
                            """
                            INSERT OR IGNORE INTO rag_retrievals(
                                run_id, tick, day, agent_id, role, district,
                                doc_id, layer, source_type, score, published_day,
                                kafka_offset, hit_idx
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (
                                run_id, tick, day, agent_id,
                                str(payload.get("role", "")),
                                str(payload.get("district", "")),
                                str(hit.get("doc_id", "MEM")),
                                str(hit.get("layer", "episodique")),
                                str(hit.get("source_type", "memoire_agent")),
                                float(hit.get("score", 0.0)),
                                int(hit.get("published_day", day)),
                                int(offset),
                                idx,
                            ),
                        )

            self.conn.commit()
            return True

    # ───────────── REQUÊTES ANALYTIQUES (F5, F6, E3) ─────────────

    def list_runs(self, only_replayable: bool = False, limit: int = 30) -> list[dict[str, Any]]:
        sql = """
            SELECT r.*,
                   (SELECT COUNT(*) FROM snapshots s WHERE s.run_id = r.run_id) AS snapshots_count
            FROM runs r
        """
        if only_replayable:
            sql += " WHERE EXISTS (SELECT 1 FROM snapshots s WHERE s.run_id = r.run_id) "
        sql += " ORDER BY r.started_at DESC, r.run_id DESC LIMIT ?"
        with self._lock:
            rows = self.conn.execute(sql, (int(limit),)).fetchall()
        return [dict(r) for r in rows]

    def get_replay_ticks(self, run_id: str) -> list[int]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT tick FROM snapshots WHERE run_id = ? ORDER BY tick ASC",
                (run_id,),
            ).fetchall()
        return [int(r["tick"]) for r in rows]

    def get_snapshot(self, run_id: str, tick: int) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT state_zlib FROM snapshots WHERE run_id = ? AND tick = ?",
                (run_id, int(tick)),
            ).fetchone()
        if not row:
            return None
        return json.loads(zlib.decompress(row["state_zlib"]).decode("utf-8"))

    def latest_replayable_run_id(self, exclude_run_id: str = "") -> str | None:
        with self._lock:
            row = self.conn.execute(
                """
                SELECT run_id, COUNT(*) AS cnt
                FROM snapshots
                WHERE run_id != ?
                GROUP BY run_id
                HAVING cnt >= 2
                ORDER BY MAX(tick) DESC, run_id DESC
                LIMIT 1
                """,
                (exclude_run_id,),
            ).fetchone()
            if not row:
                row = self.conn.execute(
                    """
                    SELECT run_id, COUNT(*) AS cnt
                    FROM snapshots
                    GROUP BY run_id
                    ORDER BY cnt DESC, run_id DESC
                    LIMIT 1
                    """
                ).fetchone()
        return str(row["run_id"]) if row else None

    def compare_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        """Requête SQL comparative multi-runs (F5)."""
        sql = """
            SELECT
                r.run_id, r.mode, r.exec_mode, r.seed, r.merchant_aid,
                r.last_tick, r.last_day, r.total_events, r.total_tokens,
                r.llm_calls, r.llm_errors, r.dlq_events,
                r.peak_infected, r.final_dead, r.dominant_narrative,
                ROUND(AVG(tm.confinement_rate), 3) AS avg_confinement_rate,
                ROUND(AVG(tm.commercant_open_rate), 3) AS avg_merchant_open_rate,
                ROUND(AVG(tm.narrative_consensus), 3) AS avg_narrative_consensus,
                ROUND(AVG(tm.avg_decision_sim_lag_sec), 2) AS avg_sim_lag_sec,
                (SELECT COUNT(*) FROM snapshots s WHERE s.run_id = r.run_id) AS snapshots_count
            FROM runs r
            LEFT JOIN tick_metrics tm ON tm.run_id = r.run_id
            GROUP BY r.run_id
            ORDER BY r.started_at DESC, r.run_id DESC
            LIMIT ?
        """
        with self._lock:
            rows = self.conn.execute(sql, (int(limit),)).fetchall()
        return [dict(r) for r in rows]

    def trace_events(
        self,
        run_id: str,
        tick_from: int = 0,
        tick_to: int = 10**9,
        event_type: str = "",
        agent_id: int | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Traçabilité F6 : remonte d'un run/tick/indicateur aux événements bruts Kafka."""
        clauses = ["run_id = ?", "tick >= ?", "tick <= ?"]
        params: list[Any] = [run_id, int(tick_from), int(tick_to)]
        if event_type:
            clauses.append("event_type = ?")
            params.append(event_type)
        if agent_id is not None:
            clauses.append("agent_id = ?")
            params.append(int(agent_id))
        params.append(int(limit))
        sql = f"""
            SELECT id, topic, kafka_partition, kafka_offset, event_type,
                   sim_time_emitted, sim_time_processed, tick, day, phase, clock,
                   agent_id, payload_json
            FROM events
            WHERE {' AND '.join(clauses)}
            ORDER BY id ASC
            LIMIT ?
        """
        with self._lock:
            rows = self.conn.execute(sql, params).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            try:
                d["payload"] = json.loads(d.pop("payload_json") or "{}")
            except json.JSONDecodeError:
                d["payload"] = {}
            out.append(d)
        return out
