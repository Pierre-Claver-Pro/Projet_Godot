# Contrat d'événements Kafka — Fièvre Grise (v1.1)

Ce document formalise le **contrat d'événements** implémenté et validé dans [`fievre-grise-docker/moteur/event_schema.py`](../fievre-grise-docker/moteur/event_schema.py) et émis par [`fievre-grise-docker/moteur/engine.py`](../fievre-grise-docker/moteur/engine.py) vers Apache Kafka.

Tout événement émis par le moteur est validé **avant publication** par `validate_event()`. Toute non-conformité (violation de schéma, JSON LLM illisible ou erreur API) est isolée dans le topic Dead Letter Queue **`fievre.dlq`** sans jamais interrompre la simulation (exigences **F4** et **A4**).

---

## 1. Topics Kafka & partitionnement

Le préfixe des topics est configurable via `KAFKA_TOPIC_PREFIX` (par défaut `fievre`). Chaque topic possède **3 partitions** (`KAFKA_NUM_PARTITIONS=3`).

| Topic | Clé de partitionnement | Types d'événements (`event_type`) | Rôle |
|---|---|---|---|
| `fievre.epidemiologie` | `str(agent_id)` ou `"global"` | `simulation_started`, `health_transition` | Cycle de vie du run et transitions d'état SEIRD (`S`, `E`, `I`, `R`, `D`) |
| `fievre.deplacements` | `str(agent_id)` | `agent_moved` | Changements de lieu des habitants (ordre garanti par habitant) |
| `fievre.dialogues` | `str(agent_id)` ou `"global"` | `message_sent`, `rumor_transmitted`, `rumor_injected`, `official_announced`, `merchant_aid_changed` | Conversations entre agents, propagation de rumeur et leviers injectés en direct |
| `fievre.llm` | `str(agent_id)` | `llm_decision`, `llm_error` | Décisions structurées des agents LLM, latences, tokens, documents RAG rappelés (`rag_hits`) et erreurs d'appel |
| `fievre.metriques` | `"global"` | `tick_metrics`, `sync_barrier_completed` | Séries temporelles SEIRD, indicateurs d'émergence et barrières de synchronisation C4 |
| `fievre.dlq` | `str(agent_id)` ou `"dlq"` | *(enveloppe DLQ dédiée, champ `reason`)* | Isolation des violations de schéma (`schema_validation_failed`), JSON malformés (`llm_malformed_json`) et erreurs API (`llm_api_error`) |

> **Garantie d'ordre** : partitionner par `agent_id` garantit que tous les événements d'un même habitant dans un topic donné sont consommés dans l'ordre exact d'émission. Le consommateur [`kafka_to_sqlite.py`](../fievre-grise-docker/moteur/kafka_to_sqlite.py) déduplique chaque message par `(topic, kafka_partition, kafka_offset)`.

---

## 2. Enveloppe commune (v1.1)

Tous les événements métier des 5 topics principaux partagent la même enveloppe JSON à **double horodatage** (`sim_time_emitted` et `sim_time_processed`, exigences **C3** et **C6**) :

```json
{
  "schema_version": "1.1",
  "run_id": "llm_sync_seed42_20261211T110908Z",
  "mode": "llm",
  "exec_mode": "sync",
  "seed": 42,
  "event_type": "health_transition",
  "ts_utc": "2026-12-11T11:09:15.412000+00:00",
  "sim_time_emitted": 42.0,
  "sim_time_processed": 42.0,
  "tick": 42,
  "day": 1,
  "phase": "matin",
  "clock": "09:30",
  "agent_id": 5,
  "payload": {}
}
```

### Contraintes de validation sur l'enveloppe (`validate_event`)

| Champ | Type | Contrainte stricte |
|---|---|---|
| `schema_version` | `string` | Doit être exactement `"1.1"` |
| `run_id` | `string` | Non vide |
| `mode` | `string` | Enum : `"llm"` \| `"baseline"` \| `"replay"` |
| `exec_mode` | `string` | Enum : `"sync"` \| `"async"` |
| `seed` | `integer` | Entier (booléen rejeté) |
| `event_type` | `string` | Non vide |
| `ts_utc` | `string` | Horodatage ISO-8601 UTC non vide |
| `sim_time_emitted` | `number` | $\ge 0$ (temps simulé en secondes à l'initiation de l'action/décision) |
| `sim_time_processed` | `number` | $\ge 0$ et **invariant causal C6** : `sim_time_emitted <= sim_time_processed` |
| `tick` | `integer` | $\ge 0$ |
| `day` | `integer` | $\ge 1$ |
| `phase` | `string` | Enum : `"matin"` \| `"après-midi"` \| `"soir"` \| `"nuit"` |
| `clock` | `string` | Format `"HH:MM"` (contient `":"`) |
| `agent_id` | `integer \| null` | Entier ou `null` pour les événements globaux |
| `payload` | `object` | Objet JSON vérifié selon `event_type` |

### Enums métier contrôlés

- **États de santé (`VALID_HEALTH`)** : `"S"`, `"E"`, `"I"`, `"R"`, `"D"`
- **Lieux (`VALID_PLACES`)** : `"nord"`, `"sud"`, `"marche"`, `"atelier"`, `"puits"`, `"dispensaire"`, `"ecole"`, `"maison"`
- **Camps narratifs (`VALID_NARRATIVES`)** : `"deni"`, `"rumeur"`, `"sanitaire"`
- **Niveaux de croyance (`belief`)** : `0` (sceptique / normal), `1` (doute), `2` (inquiet / convaincu)

---

## 3. Schémas des payloads par topic et `event_type`

### 3.1 Topic `fievre.epidemiologie`

#### `simulation_started` (`agent_id: null`)
- **Champs requis** : `run_id`, `mode`, `exec_mode`, `seed`, `total_agents`
```json
{
  "run_id": "llm_async_seed42_20261211T110803Z",
  "mode": "llm",
  "exec_mode": "async",
  "baseline": false,
  "merchant_aid": false,
  "seed": 42,
  "sync_every_sim_sec": 45.0,
  "total_agents": 16,
  "adults": 12,
  "children": 4,
  "households": 12,
  "initial_infected": [3, 9],
  "initial_rumor": [12]
}
```

#### `health_transition` (`agent_id: int`)
- **Champs requis** : `name`, `role`, `from` (`VALID_HEALTH`), `to` (`VALID_HEALTH`)
```json
{
  "name": "Agent 04",
  "role": "ouvrier",
  "district": "sud",
  "house": 3,
  "place": "atelier",
  "from": "S",
  "to": "E",
  "infected_nearby": 2
}
```
*(Le champ `infected_nearby` est présent lors des transitions `S -> E`.)*

---

### 3.2 Topic `fievre.deplacements`

#### `agent_moved` (`agent_id: int`)
- **Champs requis** : `name`, `from_place` (`VALID_PLACES`), `to_place` (`VALID_PLACES`)
```json
{
  "name": "Agent 01",
  "role": "commerçant",
  "district": "nord",
  "house": 0,
  "from_place": "maison",
  "to_place": "marche",
  "reason": "programme"
}
```

---

### 3.3 Topic `fievre.dialogues`

#### `message_sent` (`agent_id: int` = émetteur)
- **Champs requis** : `from_id`, `to_id`, `place`, `text`
```json
{
  "from_id": 12,
  "from_name": "Agent 12",
  "from_role": "charismatique",
  "from_district": "sud",
  "to_id": 8,
  "to_name": "Agent 08",
  "to_role": "parent",
  "to_district": "sud",
  "place": "puits",
  "house": 11,
  "text": "L'eau du puits a un goût bizarre, le dispensaire nous cache quelque chose.",
  "rumor": true,
  "from_llm": true
}
```

#### `rumor_transmitted` (`agent_id: int` = destinataire qui adopte la rumeur)
- **Champs requis** : `name`, `source_id`, `place`, `rumor_text`
```json
{
  "name": "Agent 08",
  "district": "sud",
  "source_id": 12,
  "source_name": "Agent 12",
  "place": "puits",
  "rumor_text": "l'eau du puits du quartier bas est contaminée"
}
```

#### `rumor_injected` (`agent_id: null`) — levier live
- **Champs requis** : `rumor_text`, `targets`
```json
{
  "rumor_text": "l'eau du puits du quartier bas est contaminée",
  "targets": [12, 8]
}
```

#### `official_announced` (`agent_id: null`) — levier live
- **Champs requis** : `text`
```json
{
  "text": "la fièvre grise passe par les contacts rapprochés, pas par l'eau du puits ; isolez-vous si vous êtes fiévreux"
}
```

#### `merchant_aid_changed` (`agent_id: null`) — levier live
- **Champs requis** : `merchant_aid`, `text`
```json
{
  "merchant_aid": true,
  "text": "le conseil municipal verse une aide financière aux commerçants qui ferment leur étal"
}
```

---

### 3.4 Topic `fievre.llm`

#### `llm_decision` (`agent_id: int`)
- **Champs requis** : `name`, `brain`, `model`, `plan` (liste non vide), `belief` (`0|1|2`), `narrative` (`VALID_NARRATIVES`), `total_tokens`
```json
{
  "name": "Agent 11",
  "role": "soignante",
  "district": "nord",
  "exec_mode": "sync",
  "sim_lag_sec": 0.0,
  "brain": "gemini",
  "provider": "gemini",
  "model": "gemini-flash-lite-latest",
  "place": "dispensaire",
  "health": "S",
  "latency_sec": 1.48,
  "prompt_tokens": 712,
  "completion_tokens": 103,
  "total_tokens": 815,
  "plan": ["dispensaire", "maison"],
  "say": "Évitez les rassemblements et isolez-vous dès les premiers symptômes.",
  "belief": 2,
  "narrative": "sanitaire",
  "open_shop": null,
  "cash_days": null,
  "keep_kids_home": null,
  "recalled_count": 4,
  "rag_hits": [
    {
      "doc_id": "COR-DISP-01",
      "layer": "corpus",
      "source_type": "bulletin_dispensaire",
      "score": 0.412,
      "published_day": 1
    }
  ],
  "reasoning": "Je reste au dispensaire pour appliquer les consignes sur les contacts."
}
```
*(Pour un `commerçant`, `open_shop` et `cash_days` sont renseignés ; pour un `parent`, `keep_kids_home` est renseigné.)*

#### `llm_error` (`agent_id: int`)
- **Champs requis** : `name`, `brain`, `model`, `error`
```json
{
  "name": "Agent 07",
  "role": "commerçant",
  "brain": "reasoning",
  "provider": "groq",
  "model": "openai/gpt-oss-120b",
  "error": "HTTPStatusError: 429 Too Many Requests"
}
```

---

### 3.5 Topic `fievre.metriques`

#### `tick_metrics` (`agent_id: null`, émis tous les `KAFKA_METRICS_EVERY` ticks, défaut `5`)
- **Champs requis** : `seird`, `indicators`, `tokens_total`
```json
{
  "seird": {"S": 13, "E": 1, "I": 2, "R": 0, "D": 0},
  "at_home": 5,
  "ref_seird": {"S": 12.84, "E": 0.72, "I": 2.11, "R": 0.31, "D": 0.02},
  "indicators": {
    "confinement_rate": 0.313,
    "rumor_rate": 0.375,
    "belief_consensus": 0.583,
    "dominant_narrative": "rumeur",
    "narrative_consensus": 0.583,
    "narrative_entropy": 0.841,
    "narrative_counts": {"deni": 2, "rumeur": 7, "sanitaire": 3},
    "nord_sanitaire_rate": 0.429,
    "sud_sanitaire_rate": 0.0,
    "commercant_open_rate": 1.0,
    "kids_home_rate": 0.25,
    "merchant_aid": false,
    "exec_mode": "async",
    "sync_rounds": 0,
    "sync_wait_total_sec": 0.0,
    "avg_decision_sim_lag_sec": 1.56,
    "llm_calls": 18,
    "llm_errors": 1,
    "temporal_violations": 0,
    "rag_corpus_hits": 44,
    "dlq_events": 1,
    "schema_violations": 0,
    "avg_llm_latency_sec": 1.52
  },
  "messages_total": 42,
  "tokens_total": 14650,
  "tokens_by_model": {
    "gemini-flash-lite-latest": 11420,
    "openai/gpt-oss-20b": 3230
  }
}
```

#### `sync_barrier_completed` (`agent_id: null`, uniquement en mode `EXEC_MODE=sync`)
- **Champs requis** : `round`, `sim_time_t`, `wall_wait_sec`, `agents_total`, `agents_decided`
```json
{
  "round": 2,
  "sim_time_t": 90.0,
  "wall_wait_sec": 18.42,
  "agents_total": 12,
  "agents_decided": 12,
  "agents_failed": 0
}
```

---

### 3.6 Topic `fievre.dlq` (Dead Letter Queue)

Construit par `build_dlq_record()` dans [`event_schema.py`](../fievre-grise-docker/moteur/event_schema.py). Trois motifs (`reason`) sont produits par le moteur :
- `schema_validation_failed` : événement rejeté par `validate_event()` (testable en direct via `POST http://localhost:8000/test/dlq`, qui injecte volontairement une transition invalide `S -> ZOMBIE`).
- `llm_malformed_json` : réponse LLM impossible à parser en JSON structuré.
- `llm_api_error` : erreur réseau, HTTP 429/503 ou timeout fournisseur après épuisement des fallbacks.

```json
{
  "schema_version": "1.1",
  "dlq_ts_utc": "2026-12-11T11:10:02.184000+00:00",
  "run_id": "llm_sync_seed42_20261211T110908Z",
  "agent_id": 999,
  "sim_time": 0.0,
  "source_topic": "fievre.epidemiologie",
  "reason": "schema_validation_failed",
  "validation_errors": [
    "transition santé invalide: S -> ZOMBIE"
  ],
  "raw_event": {
    "schema_version": "1.1",
    "event_type": "health_transition",
    "agent_id": 999,
    "payload": {
      "name": "TestInvalide",
      "role": "ouvrier",
      "from": "S",
      "to": "ZOMBIE"
    }
  }
}
```
