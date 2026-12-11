# Rapport d'analyse expérimentale — Fièvre Grise (Corvale)

- **Base analytique SQLite** : `corvale_history.db` (10274 événements Kafka ingérés, 27 runs, 65 événements isolés en DLQ `fievre.dlq`).
- **Garde-fou temporel RAG (C6)** : `0` violation(s) temporelle(s) détectée(s) sur l'ensemble des récupérations.

## 1. Comparaison multi-configurations (moyenne ± écart-type, E1 / E2 / C5)

| Config | Runs | Pic infectés | Décès finaux | Confinement (%) | Étals ouverts (%) | Sanitaire Nord / Sud (%) | Tokens moyens | Lag sim (s) | Latence LLM (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `all_reasoning` | 1 | 2.00 ± 0.00 | 0.00 ± 0.00 | 23.7 ± 0.0 | 100.0 ± 0.0 | 29% / 0% | 0 ± 0 | 0.00 | 0.00 |
| `baseline` | 5 | 2.00 ± 0.00 | 0.00 ± 0.00 | 45.5 ± 2.4 | 66.8 ± 25.3 | 77% / 3% | 0 ± 0 | 0.00 | 0.00 |
| `baseline_aid` | 5 | 2.00 ± 0.00 | 0.00 ± 0.00 | 23.8 ± 23.9 | 39.6 ± 43.8 | 35% / 0% | 0 ± 0 | 0.00 | 0.00 |
| `llm_async` | 10 | 2.00 ± 0.00 | 0.10 ± 0.32 | 27.8 ± 7.9 | 96.5 ± 10.9 | 30% / 0% | 10036 ± 21065 | 1.56 | 3.43 |
| `llm_async_aid` | 1 | 2.00 ± 0.00 | 0.00 ± 0.00 | 27.2 ± 0.0 | 100.0 ± 0.0 | 29% / 0% | 2629 ± 0 | 6.60 | 0.96 |
| `llm_sync` | 1 | 2.00 ± 0.00 | 0.00 ± 0.00 | 27.9 ± 0.0 | 100.0 ± 0.0 | 29% / 0% | 21956 ± 0 | 0.00 | 4.26 |

## 2. Sobriété par modèle et fournisseur (E5)

| Cerveau | Fournisseur | Modèle | Appels | Prompt tok | Complétion tok | Total tok | Moy tok/appel | Latence moy (s) |
|---|---|---|---:|---:|---:|---:|---:|---:|
| `gemini` | gemini | `gemini-flash-lite-latest` | 133 | 94607 | 13703 | 108310 | 814.4 | 1.52 |
| `groq` | gemini | `gemma-4-26b-a4b-it` | 12 | 8244 | 1296 | 9540 | 795.0 | 6.59 |
| `gemini` | gemini | `gemini-3.1-flash-lite` | 1 | 612 | 106 | 718 | 718.0 | 21.31 |

## 3. Audit de récupération RAG (F2 & Question 5 du jury)

| Doc ID | Couche | Type de source | Récupérations | Nord | Sud | Score BM25 moy | Violations C6 |
|---|---|---|---:|---:|---:|---:|---:|
| `COR-RUM-01` | corpus | rumeur_quartier | 104 | 82 | 22 | 0.998 | 0 |
| `COR-DISP-02` | corpus | bulletin_dispensaire | 34 | 34 | 0 | 0.384 | 0 |
| `COR-ARCH-01` | corpus | archive_epidemie | 33 | 15 | 18 | 0.436 | 0 |
| `COR-ARCH-02` | corpus | archive_epidemie | 25 | 25 | 0 | 0.76 | 0 |
| `COR-DISP-01` | corpus | bulletin_dispensaire | 19 | 18 | 1 | 0.281 | 0 |
| `COR-HYG-01` | corpus | fiche_hygiene | 19 | 14 | 5 | 0.324 | 0 |
| `COR-HYG-02` | corpus | fiche_hygiene | 13 | 13 | 0 | 0.294 | 0 |
| `COR-RUM-03` | corpus | rumeur_quartier | 13 | 3 | 10 | 0.506 | 0 |
| `COR-RUM-04` | corpus | rumeur_quartier | 12 | 12 | 0 | 0.569 | 0 |
| `EP-A11-003` | episodique | memoire_agent | 9 | 9 | 0 | 0.909 | 0 |
| `EP-A12-002` | episodique | memoire_agent | 9 | 0 | 9 | 1.0 | 0 |
| `EP-A11-019` | episodique | memoire_agent | 8 | 8 | 0 | 0.9 | 0 |
| `EP-A01-002` | episodique | memoire_agent | 7 | 7 | 0 | 0.769 | 0 |
| `EP-A05-005` | episodique | memoire_agent | 7 | 7 | 0 | 0.979 | 0 |
| `EP-A06-001` | episodique | memoire_agent | 6 | 6 | 0 | 0.957 | 0 |

### Exemples tracés (récupération pertinente vs trompeuse)
- **Récupération pertinente** (`llm_sync_seed42_llm_sync_20261211T110908Z`, J1 tick 80) — **Agent 11** (soignante, nord, `gemini-flash-lite-latest`) a retrouvé `COR-DISP-01, EP-A11-003, EP-A11-007, COR-RUM-01` → camp **`sanitaire`** : _Je reste cloitrée au dispensaire pour me protéger et appliquer les consignes strictes sur les contacts._
- **Récupération trompeuse** (`llm_sync_seed42_llm_sync_20261211T110908Z`, J1 tick 80) — **Agent 12** (charismatique, sud, `gemini-flash-lite-latest`) a retrouvé `COR-RUM-01, COR-ARCH-01, EP-A12-001, EP-A12-002` (archive ancienne / tract du quartier bas) → camp **`rumeur`** : _Je vais vérifier l'eau du puits au Quartier Bas car je ne crois pas aux mensonges du dispensaire sur les contacts._

## 4. Graphiques générés (`data/analyse/`)

- `courbes_seird_comparaison.svg` : courbes $I(t)$ Baseline vs Multi-LLM vs SIR théorique
- `emergence_recits_polarisation.svg` : consensus narratif, polarisation Nord/Sud et ouverture des étals
- `sobriete_tokens_latence.svg` : consommation en tokens par configuration
- `audit_rag_sources.svg` : distribution des sources documentaires Corvale rappelées
