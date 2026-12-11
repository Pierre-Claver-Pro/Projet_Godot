# Rapport Hybride — Fièvre Grise (Village de Corvale)

> **Projet 5A IABD — Mondes Vivants**  
> *Simulation multi-agents hybride (LLM + règles), événementielle (Kafka), observable en 3D (Godot) et reproductible (SQLite + Rejeu).*

---

## 1. Problématique & conception du monde fictif (Corvale)

Le projet modélise la propagation d'une épidémie respiratoire inconnue (**la fièvre grise**) et de ses **récits concurrents** dans le village fictif de **Corvale** (16 habitants : 12 adultes pilotés par LLM et 4 enfants pilotés par règles, répartis en 12 foyers individuels + 2 logements au dispensaire).

### Géographie sociale & asymétrie de confiance
- **Quartier Nord (6 maisons individuelles + Dispensaire)** : proximité du dispensaire, confiance initiale élevée envers les soignantes (`75 %`), exposition accrue aux bulletins officiels et fiches d'hygiène.
- **Quartier Sud / Quartier Bas (6 maisons individuelles, proche du vieux puits)** : méfiance initiale envers les autorités (`30 %`), mémoire locale d'une ancienne épidémie (« la fièvre des marais » d'il y a 20 ans), terreau fertile pour la rumeur accusant l'eau du puits.
- **Lieux publics structurants** : Marché (7 étals dont 2 tenus par les commerçants avec panneau en direct `OUVERT` / `FERMÉ` et suivi de trésorerie en jours), École, Atelier (lieu d'apparition des 2 patients zéro ouvriers), Puits et Dispensaire.

### Logique métier & dilemmes observables (D1–D3)
- **Dilemme économique des commerçants** : chaque commerçant dispose d'une `tresorerie_jours` (initialement `2,0 j`) et décide explicitement `open_shop: true/false`. Sans aide municipale (`MERCHANT_AID=0`), chaque jour fermé consomme `1,0 j` de réserve ; l'activation du levier `MERCHANT_AID=1` compense les pertes et permet de tester son impact sur la fermeture volontaire des étals.
- **Couplage agent LLM → agents à règles (A5–A6)** : les 4 enfants (`no_llm=True`, `0 token`) suivent des règles déterministes école/maison, mais sont couplés à la décision `keep_kids_home` de leur parent LLM. Lorsqu'un parent décide de confiner sa famille (ex. `Agent 09` en run `llm_sync` décidant `enfants=MAISON`), ses enfants cessent d'aller à l'école sans consommer le moindre token.
- **Émergence du récit partagé (B1–B3)** : chaque adulte se positionne à chaque décision sur un des 3 camps narratifs — `deni` (*simple rhume*), `rumeur` (*eau du puits contaminée*), ou `sanitaire` (*contacts rapprochés*) — mesurés en continu via le consensus narratif, l'entropie normalisée $H \in [0, 1]$ et la polarisation Nord vs Sud.

---

## 2. Architecture technique & justification des choix (F3, F4, C3–C6)

### Framework interne explicable
Aucune boîte noire (ni LangChain ni framework opaque) : le moteur (`engine.py`, `rag_memory.py`, `event_schema.py`, `history_store.py`, `kafka_to_sqlite.py`) est écrit en Python asynchrone (`FastAPI` + `httpx` + `aiokafka` + `sqlite3`), 100 % inspectable et reproductible sur un PC standard (16 Go RAM, 0 GPU requis).

### Séparation des 4 couches de stockage (F3)
1. **Apache Kafka (KRaft, 6 topics)** : bus événementiel asynchrone (`fievre.epidemiologie`, `fievre.deplacements`, `fievre.dialogues`, `fievre.llm`, `fievre.metriques`, `fievre.dlq`). Clé de partitionnement = `agent_id` (ordre chronologique garanti par habitant).
2. **RAM (`Sim` dans `engine.py`)** : état courant du monde servi à Godot à `< 1 ms` par WebSocket.
3. **SQLite (`data/corvale_history.db`)** : persistance analytique alimentée en continu par le consommateur Kafka (`kafka_to_sqlite.py`) avec déduplication `(topic, partition, offset)`. Contient 6 tables (`runs`, `events`, `tick_metrics`, `llm_decisions`, `rag_retrievals`, `snapshots` compressés zlib) permettant les requêtes multi-runs (**F5**), la remontée d'un indicateur aux événements bruts (**F6**) et le **rejeu exact sans appel LLM** dans Godot (**E3**).
4. **JSON + BM25 local (`corpus_corvale.json` + `rag_memory.json`)** : base RAG documentaire et épisodique (`< 5 ms`, 0 appel API, 0 GPU).

### Contrat d'événements versionné & Dead Letter Queue (F4 & A4)
- Enveloppe v1.1 (`schema_version = "1.1"`) à **double horodatage** (`sim_time_emitted` et `sim_time_processed`, exigence C3/C6) validée par `event_schema.py` avant toute publication Kafka.
- Toute violation de schéma (ex. test live `POST /test/dlq` avec transition `S → ZOMBIE`), tout JSON malformé renvoyé par un LLM (`llm_malformed_json`) et toute erreur API (`llm_api_error`) est routé vers **`fievre.dlq`** sans jamais interrompre la simulation (65 événements isolés proprement sur nos campagnes, 0 crash moteur).

### Horloge simulée explicite & Modes Synchrone / Asynchrone (C4 & C5)
- **Horloge** : `day`, `phase` (`matin`, `après-midi`, `soir`, `nuit`), `clock` (`06:00–24:00`), `tick` synchronisés dans Godot et dans chaque message Kafka.
- **Mode `async`** : la boucle SEIRD avance pendant les latences réseau réelles des APIs, induisant un décalage mesurable `sim_lag_sec = sim_time_processed - sim_time_emitted` (`1,56 s` à `6,60 s` en moyenne).
- **Mode `sync` (barrière synchrone C4)** : à chaque pas de décision (et après chaque événement majeur), l'horloge simulée se fige (`partial: true` envoyé à Godot pour garder l'UI fluide) jusqu'à réception des décisions de tous les adultes LLM, qui sont ensuite appliquées simultanément au même instant simulé (`sim_lag_sec = 0,00 s`).

---

## 3. Système RAG à deux couches & audit de récupération (F1, F2, C6)

### Corpus maison de Corvale (18 documents datés)
Rédigé intégralement pour le projet dans `data/corpus_corvale.json`, couvrant les 5 sources attendues :
1. **Bulletins du dispensaire** (`COR-DISP-01` à `05`, publiés de J1 07:00 à J4 09:00)
2. **Fiches d'hygiène** (`COR-HYG-01` à `03`)
3. **Délibérations du conseil municipal** (`COR-CONS-01` à `03`, marché, aide commerçants, restrictions)
4. **Rumeurs et tracts de quartier** (`COR-RUM-01` à `05`)
5. **Archives d'une épidémie ancienne** (`COR-ARCH-01` et `02`, *la fièvre des marais* d'il y a 20 ans)

### Garde-fou temporel C6 & affinité située
- Tout document dont `(published_day, published_hour) > (sim.day, sim.sim_hour())` est **strictement filtré** avant le scoring BM25. **Résultat constaté : `0` violation temporelle C6** sur l'ensemble des campagnes.
- Une pondération légère d'affinité par quartier/rôle modélise l'accès réaliste à l'information (les habitants du Sud tombent plus souvent sur les tracts du Quartier Bas et l'archive `COR-ARCH-01`, les soignantes sur `COR-DISP-*`).

### Audit F2 : exemples réels tracés dans SQLite
- **Récupération pertinente** (`llm_sync_seed42`, J1 tick 80) : **Agent 11** (soignante, Quartier Nord, `gemini-flash-lite-latest`) retrouve `COR-DISP-01, EP-A11-003, EP-A11-007, COR-RUM-01` → adopte le camp **`sanitaire`** : *« Je reste cloîtrée au dispensaire pour me protéger et appliquer les consignes strictes sur les contacts. »*
- **Récupération trompeuse** (`llm_sync_seed42`, J1 tick 80) : **Agent 12** (charismatique, Quartier Sud, `gemini-flash-lite-latest`) retrouve `COR-RUM-01, COR-ARCH-01, EP-A12-001, EP-A12-002` (archive ancienne du puits + tract) → bascule dans le camp **`rumeur`** : *« Je vais vérifier l'eau du puits au Quartier Bas car je ne crois pas aux mensonges du dispensaire sur les contacts. »*

---

## 4. Résultats expérimentaux & bilan de sobriété (E1–E5)

> *Tableaux issus directement de `fievre-grise-docker/data/analyse/rapport_analyse.md` (10 274 événements Kafka ingérés dans `corvale_history.db`, 27 runs).*

### 4.1 Comparaison multi-configurations (moyenne ± écart-type)

| Config | Runs | Pic infectés | Décès finaux | Confinement (%) | Étals ouverts (%) | Sanitaire Nord / Sud (%) | Tokens moyens | Lag sim (s) | Latence LLM (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline` | 5 | 2,00 ± 0,00 | 0,00 ± 0,00 | 45,5 ± 2,4 | 66,8 ± 25,3 | 77% / 3% | 0 ± 0 | 0,00 | 0,00 |
| `baseline_aid` | 5 | 2,00 ± 0,00 | 0,00 ± 0,00 | 23,8 ± 23,9 | 39,6 ± 43,8 | 35% / 0% | 0 ± 0 | 0,00 | 0,00 |
| `llm_async` | 10 | 2,00 ± 0,00 | 0,10 ± 0,32 | 27,8 ± 7,9 | 96,5 ± 10,9 | 30% / 0% | 10 036 ± 21 065 | 1,56 | 3,43 |
| `llm_async_aid` | 1 | 2,00 ± 0,00 | 0,00 ± 0,00 | 27,2 ± 0,0 | 100,0 ± 0,0 | 29% / 0% | 2 629 ± 0 | 6,60 | 0,96 |
| `llm_sync` | 1 | 2,00 ± 0,00 | 0,00 ± 0,00 | 27,9 ± 0,0 | 100,0 ± 0,0 | 29% / 0% | 21 956 ± 0 | 0,00 | 4,26 |

### 4.2 Sobriété par modèle (E5)

| Cerveau | Modèle | Appels | Prompt tok | Complétion tok | Total tok | Moy tok/appel | Latence moy (s) |
|---|---|---:|---:|---:|---:|---:|---:|
| `gemini` | `gemini-flash-lite-latest` | 133 | 94 607 | 13 703 | 108 310 | 814,4 | 1,52 |
| `groq` (fallback) | `gemma-4-26b-a4b-it` | 12 | 8 244 | 1 296 | 9 540 | 795,0 | 6,59 |
| `gemini` (préc.) | `gemini-3.1-flash-lite` | 1 | 612 | 106 | 718 | 718,0 | 21,31 |
| `regles` (enfants) | Déterministe (couplé parent) | — | 0 | 0 | **0** | 0,0 | < 0,001 |

**Enseignements clés :**
1. **Sobriété hybride** : les 4 enfants (25 % de la population) consomment **0 token** tout en reflétant les décisions familiales des parents LLM. Un modèle léger (`gemini-flash-lite-latest`, `1,52 s` de latence) répond **4,3× plus vite** qu'un modèle 26B (`6,59 s`) pour un volume comparable (~800 tokens/décision).
2. **Compromis Sync vs Async (C5)** : le mode `sync` garantit une fraîcheur parfaite (`lag = 0,00 s`) et une lecture causale exacte, mais multiplie le temps d'exécution réel par **~9,5×** (`499,4 s` pour 3 barrières contre `52,3 s` en `async`) à cause des barrières d'attente et des limites de débit Free Tier.
3. **Ce que la Baseline ne capture pas (E1)** : en `baseline`, les agents appliquent un seuil mécanique (ex. fermeture automatique dès `belief=2` et adhésion sanitaire à 77 % au Nord dès l'annonce officielle), alors que les agents LLM produisent de vrais **arbitrages situés** : défiance persistante au Sud alimentée par l'archive `COR-ARCH-01`, maintien d'ouverture des étals tant que le loyer menace, et contre-discours spontanés des figures charismatiques.

### 4.3 Graphiques générés (`fievre-grise-docker/data/analyse/`)
- `courbes_seird_comparaison.svg` — Courbes $I(t)$ Baseline vs Multi-LLM vs SIR théorique
- `emergence_recits_polarisation.svg` — Consensus narratif, polarisation Nord/Sud et ouverture des étals
- `sobriete_tokens_latence.svg` — Consommation moyenne en tokens par configuration
- `audit_rag_sources.svg` — Distribution des 5 sources du corpus Corvale rappelées par le RAG

*(Note avant rendu final : après renouvellement de `GROQ_API_KEY` dans `.env`, relancer `run_experiments.py` sur 5 graines complètes pour `llm_async`, `llm_async_aid`, `llm_sync` et `all_reasoning`, puis `consumer_analyse.py`, et insérer ici les captures d'écran de Corvale 3D.)*

---

## 5. Limites & passage à l'échelle (10× plus d'agents)

- **Ce qui tient à 10× (160 agents)** : la boucle SEIRD Python (< 5 ms/tick), Kafka (débit natif > 10 000 msg/s), SQLite (insertion groupée), le RAG BM25 local (< 5 ms), et la scène Godot 3D (géométrie voxel légère).
- **Ce qui casse à 10×** : les quotas API gratuits (RPM/TPM) sur les appels LLM individuels et le temps de barrière en mode `sync`.
- **Remédiations architecturales** : passer la proportion d'agents à règles / archétypes à 70–80 % (en ne gardant les LLM que pour les leaders d'opinion, commerçants, soignants et foyers pivots), regrouper plusieurs décisions en *batch prompts*, ou héberger un petit modèle local quantifié (vLLM / Ollama GPU) avec routage multi-fournisseurs.
