# Protocole WebSocket moteur ↔ Godot (v4.4)

Le moteur (`fievre-grise-docker/moteur/engine.py`) diffuse un état JSON sur `ws://127.0.0.1:8000/ws` à chaque tick (`TICK_SEC`, 1 s par défaut), ou en mode `partial: true` pendant l'attente d'une barrière synchrone (`EXEC_MODE=sync`).

> Pour le **contrat d'événements Apache Kafka** (6 topics `fievre.*`, enveloppe v1.1 et DLQ), voir [`../docs/CONTRAT_EVENEMENTS.md`](../docs/CONTRAT_EVENEMENTS.md).

---

## 1. Messages moteur → Godot

### 1.1 État de simulation (`type: "state"`)

```json
{
  "type": "state",
  "partial": false,
  "schema_version": "1.1",
  "run_id": "llm_async_seed42_20261211T110803Z",
  "mode": "llm",
  "exec_mode": "async",
  "sync_waiting": false,
  "sync_done": 0,
  "sync_total": 0,
  "baseline": false,
  "merchant_aid": false,
  "seed": 42,
  "day": 2,
  "phase": "matin",
  "clock": "09:35",
  "tick": 212,
  "messages_total": 64,
  "thinking": 2,
  "tokens_total": 14650,
  "tokens": {
    "total": 14650,
    "prompt": 12800,
    "completion": 1850,
    "embed": 0,
    "by_model": {"gemini-flash-lite-latest": 11420, "openai/gpt-oss-20b": 3230}
  },
  "indicators": {
    "confinement_rate": 0.313,
    "rumor_rate": 0.375,
    "dominant_narrative": "rumeur",
    "narrative_consensus": 0.583,
    "narrative_entropy": 0.841,
    "nord_sanitaire_rate": 0.429,
    "sud_sanitaire_rate": 0.0,
    "commercant_open_rate": 1.0,
    "kids_home_rate": 0.25,
    "avg_decision_sim_lag_sec": 1.56,
    "temporal_violations": 0,
    "dlq_events": 0
  },
  "kafka": {
    "connected": true,
    "sent": 412,
    "errors": 0,
    "dlq": 0,
    "schema_violations": 0
  },
  "households": [
    {"id": 0, "district": "nord", "label": "Maison Nord 1", "members": [1]}
  ],
  "agents": [
    {
      "id": 1,
      "name": "Agent 01",
      "role": "commerçant",
      "district": "nord",
      "trust_dispensary": 0.75,
      "place": "marche",
      "house": 0,
      "home_label": "Maison Nord 1",
      "parent_id": null,
      "health": "S",
      "rumor": false,
      "belief": "doute",
      "narrative": "sanitaire",
      "shop_open": true,
      "cash_days": 2.0,
      "keep_kids_home": false,
      "brain": "gemini",
      "tokens_used": 815,
      "intention": "aller à marche · plan : marche > puits > maison",
      "plan": ["marche", "puits", "maison"],
      "thinking": false,
      "reasoning": "[gemini/gemini-flash-lite-latest · sanitaire] ...",
      "memory": ["J1 09:10 · écoute Agent 08 : « ... »"],
      "recalled": ["[COR-DISP-01 · 0.41] Premiers cas à l'atelier..."]
    }
  ],
  "messages": [
    {"from": 1, "to": 8, "text": "...", "rumor": true}
  ],
  "ref": {"S": 12.84, "E": 0.72, "I": 2.11, "R": 0.31, "D": 0.02}
}
```

Champs additionnels ajoutés en **mode Rejeu SQLite** (`mode: "replay"`, 0 appel LLM) :
- `replay: true`
- `replay_run_id: "<run_id>"`
- `replay_index: 1..N`
- `replay_total: N`

### Valeurs principales
- `place` : `nord`, `sud`, `maison`, `marche`, `dispensaire`, `ecole`, `puits`, `atelier`
- `house` : identifiant de foyer (`0` à `11` pour les 12 maisons individuelles Nord/Sud + logements dispensaire)
- `phase` : `matin`, `après-midi`, `soir`, `nuit`
- `health` : `S`, `E`, `I`, `R`, `D`
- `narrative` : `deni`, `rumeur`, `sanitaire`
- `mode` : `llm`, `baseline`, `replay`
- `exec_mode` : `async`, `sync`
- `tick == 0` : réinitialise les courbes dans Godot (`curve_view.gd`)

### 1.2 Liste des runs rejouables (`type: "runs_list"`)

Envoyée en réponse à `{"cmd": "list_runs"}` :
```json
{
  "type": "runs_list",
  "runs": [
    {
      "run_id": "llm_sync_seed42_llm_sync_20261211T110908Z",
      "mode": "llm",
      "exec_mode": "sync",
      "seed": 42,
      "snapshots_count": 71
    }
  ]
}
```

---

## 2. Commandes Godot → moteur

```json
{"cmd": "pause", "value": true}
{"cmd": "speed", "value": 2.0}
{"cmd": "restart"}
{"cmd": "restart", "baseline": false, "exec_mode": "sync", "seed": 42, "merchant_aid": true}
{"cmd": "set_baseline", "value": true}
{"cmd": "set_exec_mode", "value": "sync"}
{"cmd": "merchant_aid", "value": true}
{"cmd": "inject_rumor", "text": "l'eau du puits du quartier bas est contaminée"}
{"cmd": "official", "text": "la fièvre grise passe par les contacts rapprochés"}
{"cmd": "list_runs"}
{"cmd": "start_replay", "run_id": ""}
{"cmd": "stop_replay"}
```
*(Si `run_id` est vide dans `start_replay`, le moteur sélectionne automatiquement le dernier run rejouable présent dans `corvale_history.db`.)*
