"""Contrat d'événements versionné + validateur strict + construction DLQ (exigences F4 Socle & A4 Standard).

Tout événement émis par engine.py est validé contre ce schéma avant publication Kafka.
En cas de non-conformité, l'événement est isolé dans le topic `fievre.dlq` (Dead Letter Queue)
sans jamais interrompre la simulation.
"""
from datetime import datetime, timezone
from typing import Any

SCHEMA_VERSION = "1.1"

VALID_MODES = {"llm", "baseline", "replay"}
VALID_EXEC_MODES = {"sync", "async"}
VALID_PHASES = {"matin", "après-midi", "soir", "nuit"}
VALID_HEALTH = {"S", "E", "I", "R", "D"}
VALID_PLACES = {"nord", "sud", "marche", "atelier", "puits", "dispensaire", "ecole", "maison"}
VALID_NARRATIVES = {"deni", "rumeur", "sanitaire"}

PAYLOAD_REQUIRED: dict[str, set[str]] = {
    "simulation_started": {"run_id", "mode", "exec_mode", "seed", "total_agents"},
    "health_transition": {"name", "role", "from", "to"},
    "agent_moved": {"name", "from_place", "to_place"},
    "message_sent": {"from_id", "to_id", "place", "text"},
    "rumor_transmitted": {"name", "source_id", "place", "rumor_text"},
    "rumor_injected": {"rumor_text", "targets"},
    "official_announced": {"text"},
    "merchant_aid_changed": {"merchant_aid", "text"},
    "llm_decision": {"name", "brain", "model", "plan", "belief", "narrative", "total_tokens"},
    "llm_error": {"name", "brain", "model", "error"},
    "tick_metrics": {"seird", "indicators", "tokens_total"},
    "sync_barrier_completed": {"round", "sim_time_t", "wall_wait_sec", "agents_total", "agents_decided"},
}


def validate_event(envelope: dict[str, Any]) -> list[str]:
    """Valide une enveloppe d'événement Kafka selon le contrat v1.1.

    Retourne une liste vide si l'événement est valide, sinon la liste des violations détectées.
    """
    errors: list[str] = []
    if not isinstance(envelope, dict):
        return ["envelope doit être un dictionnaire JSON"]

    if envelope.get("schema_version") != SCHEMA_VERSION:
        errors.append(f"schema_version invalide: {envelope.get('schema_version')!r} (attendu {SCHEMA_VERSION!r})")

    if not isinstance(envelope.get("run_id"), str) or not envelope["run_id"].strip():
        errors.append("run_id manquant ou vide")

    if envelope.get("mode") not in VALID_MODES:
        errors.append(f"mode invalide: {envelope.get('mode')!r}")

    if envelope.get("exec_mode") not in VALID_EXEC_MODES:
        errors.append(f"exec_mode invalide: {envelope.get('exec_mode')!r}")

    if not isinstance(envelope.get("seed"), int) or isinstance(envelope.get("seed"), bool):
        errors.append("seed doit être un entier")

    event_type = envelope.get("event_type")
    if not isinstance(event_type, str) or not event_type.strip():
        errors.append("event_type manquant ou vide")

    if not isinstance(envelope.get("ts_utc"), str) or not envelope["ts_utc"].strip():
        errors.append("ts_utc manquant")

    t_emitted = envelope.get("sim_time_emitted")
    t_proc = envelope.get("sim_time_processed")
    if not isinstance(t_emitted, (int, float)) or isinstance(t_emitted, bool) or t_emitted < 0:
        errors.append(f"sim_time_emitted invalide: {t_emitted!r}")
    if not isinstance(t_proc, (int, float)) or isinstance(t_proc, bool) or t_proc < 0:
        errors.append(f"sim_time_processed invalide: {t_proc!r}")
    if (
        isinstance(t_emitted, (int, float))
        and isinstance(t_proc, (int, float))
        and not isinstance(t_emitted, bool)
        and not isinstance(t_proc, bool)
        and t_emitted > t_proc + 1e-6
    ):
        errors.append(f"violation causale C6: sim_time_emitted ({t_emitted}) > sim_time_processed ({t_proc})")

    tick = envelope.get("tick")
    if not isinstance(tick, int) or isinstance(tick, bool) or tick < 0:
        errors.append(f"tick invalide: {tick!r}")

    day = envelope.get("day")
    if not isinstance(day, int) or isinstance(day, bool) or day < 1:
        errors.append(f"day invalide: {day!r}")

    if envelope.get("phase") not in VALID_PHASES:
        errors.append(f"phase invalide: {envelope.get('phase')!r}")

    if not isinstance(envelope.get("clock"), str) or ":" not in envelope["clock"]:
        errors.append(f"clock invalide: {envelope.get('clock')!r}")

    aid = envelope.get("agent_id")
    if aid is not None and (not isinstance(aid, int) or isinstance(aid, bool)):
        errors.append(f"agent_id invalide: {aid!r}")

    payload = envelope.get("payload")
    if not isinstance(payload, dict):
        errors.append("payload doit être un objet JSON")
        return errors

    # Contrôles spécifiques au type d'événement
    if isinstance(event_type, str) and event_type in PAYLOAD_REQUIRED:
        missing = sorted(PAYLOAD_REQUIRED[event_type] - set(payload.keys()))
        if missing:
            errors.append(f"champs payload manquants pour {event_type}: {', '.join(missing)}")

        if event_type == "health_transition":
            if payload.get("from") not in VALID_HEALTH or payload.get("to") not in VALID_HEALTH:
                errors.append(f"transition santé invalide: {payload.get('from')} -> {payload.get('to')}")
        elif event_type == "agent_moved":
            if payload.get("from_place") not in VALID_PLACES or payload.get("to_place") not in VALID_PLACES:
                errors.append(f"lieu invalide: {payload.get('from_place')} -> {payload.get('to_place')}")
        elif event_type == "llm_decision":
            if payload.get("narrative") not in VALID_NARRATIVES:
                errors.append(f"narrative invalide: {payload.get('narrative')!r}")
            b = payload.get("belief")
            if not isinstance(b, int) or isinstance(b, bool) or b not in (0, 1, 2):
                errors.append(f"belief invalide: {b!r}")
            if not isinstance(payload.get("plan"), list) or len(payload["plan"]) == 0:
                errors.append("plan doit être une liste non vide")

    return errors


def build_dlq_record(
    reason: str,
    source_topic: str,
    errors: list[str],
    raw_event: Any,
    run_id: str = "unknown",
    agent_id: int | None = None,
    sim_time: float = 0.0,
) -> dict[str, Any]:
    """Construit un enregistrement normalisé pour la Dead Letter Queue (`fievre.dlq`)."""
    return {
        "schema_version": SCHEMA_VERSION,
        "dlq_ts_utc": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "agent_id": agent_id,
        "sim_time": round(float(sim_time), 2),
        "source_topic": source_topic,
        "reason": reason,
        "validation_errors": list(errors),
        "raw_event": raw_event,
    }
