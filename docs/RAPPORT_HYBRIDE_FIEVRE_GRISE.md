# Rapport Technique — Fièvre Grise (Village de Corvale)

> **Projet 5A IABD — Mondes Vivants**  
> **Auteurs** : KOFFI Pierre-Claver Olivier & MADZAMFOUNA Destiné  
> *Simulation multi-agents hybride (LLM + règles), événementielle (Kafka), observable en 3D (Godot) et reproductible (SQLite + Rejeu).*
>
> **Documents associés :**
> - Schéma d'architecture détaillé : [`ARCHITECTURE.md`](ARCHITECTURE.md)
> - Contrat d'événements Kafka (6 topics, enveloppe v1.1, DLQ) : [`CONTRAT_EVENEMENTS.md`](CONTRAT_EVENEMENTS.md)
> - Protocole WebSocket Godot : [`../fievre-grise-godot-3d/PROTOCOL.md`](../fievre-grise-godot-3d/PROTOCOL.md)
> - Corpus fictif daté (18 documents) : [`../fievre-grise-docker/data/corpus_corvale.json`](../fievre-grise-docker/data/corpus_corvale.json)

---

## 1. Problématique & conception du monde fictif (Corvale)

Le projet modélise la propagation d'une épidémie respiratoire inconnue (**la fièvre grise**) et de ses **récits concurrents** dans le village fictif de **Corvale** (16 habitants par défaut : 12 adultes pilotés par LLM configurables via `N_AGENTS` et 4 enfants pilotés par règles, répartis en 12 foyers individuels + 2 logements au dispensaire).

### Géographie sociale & asymétrie de confiance
- **Quartier Nord (6 maisons individuelles + Dispensaire)** : proximité du dispensaire, confiance initiale élevée envers les soignantes (`75 %`), exposition accrue aux bulletins officiels et fiches d'hygiène.
- **Quartier Sud / Quartier Bas (6 maisons individuelles, proche du vieux puits)** : méfiance initiale envers les autorités (`30 %`), mémoire locale d'une ancienne épidémie (*« la fièvre des marais »* d'il y a 20 ans), terreau fertile pour la rumeur accusant l'eau du puits.
- **Lieux publics structurants** : Marché (7 étals dont 2 tenus par les commerçants avec panneau en direct `OUVERT` / `FERMÉ` et suivi de trésorerie en jours), École, Atelier (lieu d'apparition des 2 patients zéro ouvriers), Puits et Dispensaire.

### Logique métier & dilemmes observables (D1–D3)
- **Dilemme économique des commerçants** : chaque commerçant dispose d'une `tresorerie_jours` (initialement `2,0 j`) et décide explicitement `open_shop: true/false`. Sans aide municipale (`MERCHANT_AID=0`), chaque jour fermé consomme `1,0 j` de réserve ; l'activation du levier `MERCHANT_AID=1` compense les pertes et permet de tester son impact sur la fermeture volontaire des étals.
- **Couplage agent LLM → agents à règles (A5–A6)** : les 4 enfants (`no_llm=True`, `0 token`) suivent des règles déterministes école/maison, mais sont couplés à la décision `keep_kids_home` de leur parent LLM. Lorsqu'un parent décide de confiner sa famille (ex. `Agent 09` en run `llm_sync` décidant `enfants=MAISON`), ses enfants cessent d'aller à l'école sans consommer le moindre token.
- **Émergence du récit partagé (B1–B3)** : chaque adulte se positionne à chaque décision sur un des 3 camps narratifs — `deni` (*simple rhume*), `rumeur` (*eau du puits contaminée*), ou `sanitaire` (*contacts rapprochés*) — mesurés en continu via le consensus narratif, l'entropie normalisée $H \in [0, 1]$ et la polarisation Nord vs Sud.

---

## 2. Architecture technique (F3, F4, C3–C6)

```mermaid
flowchart LR
    GODOT["Godot 3D<br/>Observateur (WS)"] <-->|"ws://127.0.0.1:8000/ws"| SIM["Moteur Python (RAM)<br/>engine.py · SEIRD + Éco"]
    SIM <-->|"BM25 + filtre C6 (< 5 ms)"| RAG[("RAG 2 couches<br/>corpus_corvale.json<br/>rag_memory.json")]
    SIM <-->|"HTTPS JSON"| API["APIs LLM Multi-fournisseurs<br/>Gemini Flash Lite · Groq 20B/120B"]
    SIM -->|"Validation v1.1<br/>(event_schema.py)"| KAFKA["Apache Kafka (KRaft)<br/>5 topics métier + fievre.dlq"]
    KAFKA -->|"kafka_to_sqlite.py"| DB[("SQLite<br/>corvale_history.db")]
    DB -->|"Rejeu 0 LLM (E3)"| SIM
    KAFKA --> KUI["Kafka UI :8080"]
    DB -->|"consumer_analyse.py"| REP["CSV + 4 SVG + Rapport"]
```

*(Diagramme complet des composants et diagramme de séquence Sync/Async disponibles dans [`ARCHITECTURE.md`](ARCHITECTURE.md).)*

### Séparation des 4 couches de stockage (F3)
1. **Apache Kafka (KRaft, 6 topics)** : bus événementiel asynchrone (`fievre.epidemiologie`, `fievre.deplacements`, `fievre.dialogues`, `fievre.llm`, `fievre.metriques`, `fievre.dlq`). Clé de partitionnement = `agent_id` (ordre chronologique garanti par habitant).
2. **RAM (`Sim` dans `engine.py`)** : état courant du monde servi à Godot à `< 1 ms` par WebSocket.
3. **SQLite (`data/corvale_history.db`)** : persistance analytique alimentée en continu par le consommateur Kafka (`kafka_to_sqlite.py`) avec déduplication `(topic, partition, offset)`. Contient 6 tables (`runs`, `events`, `tick_metrics`, `llm_decisions`, `rag_retrievals`, `snapshots` compressés zlib) permettant les requêtes multi-runs (**F5**), la remontée d'un indicateur aux événements bruts (**F6**) et le **rejeu exact sans appel LLM** dans Godot (**E3**).
4. **JSON + BM25 local (`corpus_corvale.json` + `rag_memory.json`)** : base RAG documentaire et épisodique (`< 5 ms`, 0 appel API, 0 GPU).

### Contrat d'événements versionné & Dead Letter Queue (F4 & A4)
- Enveloppe v1.1 (`schema_version = "1.1"`) à **double horodatage** (`sim_time_emitted` et `sim_time_processed`, exigence C3/C6) validée par [`event_schema.py`](../fievre-grise-docker/moteur/event_schema.py) avant toute publication Kafka (spécification complète dans [`CONTRAT_EVENEMENTS.md`](CONTRAT_EVENEMENTS.md)).
- Toute violation de schéma (testable en direct via `POST /test/dlq` avec transition `S -> ZOMBIE`), tout JSON malformé renvoyé par un LLM (`llm_malformed_json`) et toute erreur API (`llm_api_error`) est routé vers **`fievre.dlq`** sans jamais interrompre la simulation (**65 événements isolés proprement** sur nos campagnes, **0 crash moteur**).

---

## 3. Justification des principaux choix techniques

Chaque décision structurante résulte d'un arbitrage explicite entre plusieurs options, appuyé par nos mesures expérimentales et nos contraintes matérielles (machine standard 16 Go RAM, sans GPU dédié).

| Axe technique | Options envisagées | Décision retenue | Mesures & éléments qui l'appuient |
|---|---|---|---|
| **Orchestration des agents** | 1. Frameworks génériques (LangChain, CrewAI, AutoGen)<br/>2. Moteur Python `asyncio` interne (`FastAPI` + `httpx`) | **Moteur interne léger** (`engine.py`), zéro boîte noire | Contrôle total du contrat JSON, de la barrière `sync`, du double horodatage et du routage DLQ ; surcharge boucle SEIRD `< 5 ms/tick` ; 0 dépendance opaque. |
| **Architecture de stockage (F3)** | 1. Fichiers JSON/CSV plats<br/>2. Tout dans PostgreSQL<br/>3. Séparation en **4 couches** (Kafka + RAM + SQLite + JSON/BM25) | **4 couches spécialisées** (Kafka KRaft bridé 512 Mo + RAM + SQLite + JSON) | État courant `< 1 ms` en RAM ; streaming multi-consommateurs et DLQ natifs via Kafka (**10 274 événements** ingérés sans perte) ; requêtes analytiques SQL F5/F6 et rejeu zlib E3 dans un fichier unique `corvale_history.db` sans consommer la RAM d'un serveur Postgres. |
| **Moteur RAG (F1/F2/C6)** | 1. Embeddings API + base vectorielle (Chroma/Qdrant)<br/>2. Embeddings locaux Ollama<br/>3. **BM25 local en 2 couches** + filtre temporel strict `C6` | **BM25 local 2 couches** (`corpus_corvale.json` + mémoire épisodique) | Latence `< 5 ms`, **0 GPU**, **0 token d'embedding**, scores BM25 directement auditables (`audit_rag_f2.csv`) et **0 violation temporelle C6** vérifiée sur l'ensemble des campagnes. |
| **Stratégie LLM & sobriété (E5)** | 1. Tout en local (Ollama sur CPU)<br/>2. Tout-LLM sur un unique grand modèle (`all_reasoning`)<br/>3. **Hybride multi-fournisseurs** (Gemini Flash Lite + Groq 20B/120B) + **enfants à règles** | **Hybride multi-fournisseurs + 25 % d'agents à règles** | Les 4 enfants consomment **0 token** tout en reflétant les décisions parentales ; `gemini-flash-lite-latest` répond en **1,52 s** (4,3× plus vite que `gemma-4-26b-a4b-it` à **6,59 s** pour ~800 tok/appel) ; le multi-fournisseurs prouve aussi que la polarisation Nord/Sud vient du contexte et non d'un biais mono-modèle. |
| **Exécution temporelle (C4/C5)** | 1. Uniquement asynchrone (temps réel pur)<br/>2. Uniquement synchrone (tour par tour bloquant)<br/>3. **Double mode sélectionnable** (`EXEC_MODE=async\|sync`) | **Double mode** avec mesure explicite de `sim_lag_sec` | `sync` garantit `sim_lag_sec = 0,00 s` (causalité parfaite) mais multiplie la durée réelle par **~9,5×** (`499,4 s` pour 3 barrières vs `52,3 s` en `async`, où `sim_lag_sec` varie de `1,56 s` à `6,60 s`). `async` sert à la démonstration interactive, `sync` aux comparaisons causales strictes. |
| **Résilience & contrat (F4/A4)** | 1. Publication Kafka non typée / crash sur JSON invalide<br/>2. **Enveloppe v1.1 validée** + fallback modèles + **`fievre.dlq`** | **Validation stricte + DLQ `fievre.dlq`** | **65 événements défectueux** (erreurs API 429/503, JSON malformés, test schéma) isolés dans `fievre.dlq` avec **0 arrêt** du moteur. |

---

## 4. Système RAG à deux couches & audit de récupération (F1, F2, C6)

### Corpus maison de Corvale (18 documents datés)
Rédigé intégralement pour le projet dans [`fievre-grise-docker/data/corpus_corvale.json`](../fievre-grise-docker/data/corpus_corvale.json), couvrant les 5 sources attendues :
1. **Bulletins du dispensaire** (`COR-DISP-01` à `05`, publiés de J1 07:00 à J4 09:00)
2. **Fiches d'hygiène** (`COR-HYG-01` à `03`)
3. **Délibérations du conseil municipal** (`COR-CONS-01` à `03`, marché, aide commerçants, restrictions)
4. **Rumeurs et tracts de quartier** (`COR-RUM-01` à `05`)
5. **Archives d'une épidémie ancienne** (`COR-ARCH-01` et `02`, *la fièvre des marais* d'il y a 20 ans)

### Garde-fou temporel C6 & affinité située
- Tout document dont `(published_day, published_hour) > (sim.day, sim.sim_hour())` est **strictement filtré** avant le scoring BM25. **Résultat constaté : `0` violation temporelle C6** sur l'ensemble des campagnes.
- Une pondération légère d'affinité par quartier/rôle modélise l'accès réaliste à l'information (les habitants du Sud tombent plus souvent sur les tracts du Quartier Bas et l'archive `COR-ARCH-01`, les soignantes sur `COR-DISP-*`).

### Audit F2 : exemples réels tracés dans SQLite
- **Récupération pertinente** (`llm_sync_seed42_llm_sync_20261211T110908Z`, J1 tick 80) : **Agent 11** (soignante, Quartier Nord, `gemini-flash-lite-latest`) retrouve `COR-DISP-01, EP-A11-003, EP-A11-007, COR-RUM-01` → adopte le camp **`sanitaire`** : *« Je reste cloîtrée au dispensaire pour me protéger et appliquer les consignes strictes sur les contacts. »*
- **Récupération trompeuse** (`llm_sync_seed42_llm_sync_20261211T110908Z`, J1 tick 80) : **Agent 12** (charismatique, Quartier Sud, `gemini-flash-lite-latest`) retrouve `COR-RUM-01, COR-ARCH-01, EP-A12-001, EP-A12-002` (archive ancienne du puits + tract) → bascule dans le camp **`rumeur`** : *« Je vais vérifier l'eau du puits au Quartier Bas car je ne crois pas aux mensonges du dispensaire sur les contacts. »*

---

## 5. Résultats expérimentaux & bilan de sobriété (E1–E5)

> *Tableaux générés automatiquement par `consumer_analyse.py` depuis `fievre-grise-docker/data/corvale_history.db` (**10 274 événements Kafka**, **27 runs**, **65 événements en DLQ** ; synthèse complète dans [`rapport_analyse.md`](../fievre-grise-docker/data/analyse/rapport_analyse.md)).*

### 5.1 Comparaison multi-configurations (moyenne ± écart-type)

| Config | Runs | Pic infectés | Décès finaux | Confinement (%) | Étals ouverts (%) | Sanitaire Nord / Sud (%) | Tokens moyens | Lag sim (s) | Latence LLM (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `baseline` | 5 | 2,00 ± 0,00 | 0,00 ± 0,00 | 45,5 ± 2,4 | 66,8 ± 25,3 | 77% / 3% | 0 ± 0 | 0,00 | 0,00 |
| `baseline_aid` | 5 | 2,00 ± 0,00 | 0,00 ± 0,00 | 23,8 ± 23,9 | 39,6 ± 43,8 | 35% / 0% | 0 ± 0 | 0,00 | 0,00 |
| `llm_async` | 10 | 2,00 ± 0,00 | 0,10 ± 0,32 | 27,8 ± 7,9 | 96,5 ± 10,9 | 30% / 0% | 10 036 ± 21 065 | 1,56 | 3,43 |
| `llm_async_aid` | 1 | 2,00 ± 0,00 | 0,00 ± 0,00 | 27,2 ± 0,0 | 100,0 ± 0,0 | 29% / 0% | 2 629 ± 0 | 6,60 | 0,96 |
| `llm_sync` | 1 | 2,00 ± 0,00 | 0,00 ± 0,00 | 27,9 ± 0,0 | 100,0 ± 0,0 | 29% / 0% | 21 956 ± 0 | 0,00 | 4,26 |
| `all_reasoning`* | 1 | 2,00 ± 0,00 | 0,00 ± 0,00 | 23,7 ± 0,0 | 100,0 ± 0,0 | 29% / 0% | 0 ± 0 | 0,00 | 0,00 |

*\*Note méthodologique sur `all_reasoning` et la taille d'échantillon* : lors de la campagne `all_reasoning` (tous les adultes dirigés vers le grand modèle sur Groq), la saturation de quota/clé API a provoqué **15 erreurs isolées dans `fievre.dlq`** (`0` token consommé) sans faire planter la simulation (preuve de résilience A4/F4). Les configurations `llm_sync` et `llm_async_aid` portent sur 1 graine enregistrée avec snapshots (71 snapshots, 140 ticks) en raison des limites de débit Free Tier ; les scripts `run_experiments.py` et `consumer_analyse.py` permettent de relancer à l'identique sur 5 graines complètes dès disponibilité d'un quota API étendu.

### 5.2 Sobriété par modèle (E5)

| Cerveau | Modèle | Appels | Prompt tok | Complétion tok | Total tok | Moy tok/appel | Latence moy (s) |
|---|---|---:|---:|---:|---:|---:|---:|
| `gemini` | `gemini-flash-lite-latest` | 133 | 94 607 | 13 703 | 108 310 | 814,4 | 1,52 |
| `groq` (fallback) | `gemma-4-26b-a4b-it` | 12 | 8 244 | 1 296 | 9 540 | 795,0 | 6,59 |
| `gemini` (préc.) | `gemini-3.1-flash-lite` | 1 | 612 | 106 | 718 | 718,0 | 21,31 |
| `regles` (enfants) | Déterministe (couplé parent) | — | 0 | 0 | **0** | 0,0 | < 0,001 |

**Enseignements clés :**
1. **Sobriété hybride** : les 4 enfants (25 % de la population) consomment **0 token** tout en reflétant les décisions familiales des parents LLM. Un modèle léger (`gemini-flash-lite-latest`, `1,52 s` de latence) répond **4,3× plus vite** qu'un modèle 26B (`6,59 s`) pour un volume comparable (~800 tokens/décision).
2. **Compromis Sync vs Async (C5)** : le mode `sync` garantit une fraîcheur parfaite (`lag = 0,00 s`) et une lecture causale exacte, mais multiplie le temps d'exécution réel par **~9,5×** (`499,4 s` pour 3 barrières contre `52,3 s` en `async`) à cause des barrières d'attente et des limites de débit Free Tier.
3. **Ce que la Baseline ne capture pas (E1)** : en `baseline`, les agents appliquent un seuil mécanique (fermeture automatique dès `belief=2` et adhésion sanitaire à 77 % au Nord dès l'annonce officielle), alors que les agents LLM produisent de vrais **arbitrages situés** : défiance persistante au Sud alimentée par l'archive `COR-ARCH-01`, maintien d'ouverture des étals tant que le loyer menace, et contre-discours spontanés des figures charismatiques.

### 5.3 Graphiques générés (`fievre-grise-docker/data/analyse/`)

- **Courbes $I(t)$ Baseline vs Multi-LLM vs SIR théorique** :
  ![Courbes SEIRD comparaison](../fievre-grise-docker/data/analyse/courbes_seird_comparaison.svg)
- **Consensus narratif, polarisation Nord/Sud et ouverture des étals** :
  ![Émergence récits et polarisation](../fievre-grise-docker/data/analyse/emergence_recits_polarisation.svg)
- **Consommation moyenne en tokens par configuration** :
  ![Sobriété tokens et latence](../fievre-grise-docker/data/analyse/sobriete_tokens_latence.svg)
- **Distribution des 5 sources du corpus Corvale rappelées par le RAG** :
  ![Audit RAG sources](../fievre-grise-docker/data/analyse/audit_rag_sources.svg)

---

## 6. Limites & passage à l'échelle (10× plus d'agents)

- **Ce qui tient à 10× (160 agents)** : la boucle SEIRD Python (`O(N)` par lieu, `< 5 ms/tick`), Apache Kafka (partitionné par `agent_id`, débit natif > 10 000 msg/s), SQLite (insertion groupée), le RAG BM25 local (`< 5 ms`), et la scène Godot 3D (géométrie voxel légère à 60 FPS).
- **Ce qui casse à 10×** : les quotas API gratuits (RPM/TPM) sur les appels LLM individuels (déjà observés sur `all_reasoning` et `gemini-3-flash-preview`) et le temps d'attente de la barrière en mode `sync` (dominé par l'agent le plus lent parmi 120 adultes).
- **Remédiations architecturales** :
  1. Porter la proportion d'agents à règles / archétypes à **70–80 %**, en réservant les LLM aux agents pivots (leaders d'opinion, commerçants, soignants, chefs de foyer) couplés aux agents à règles.
  2. Regrouper plusieurs décisions en *batch prompts* structurés.
  3. Servir un petit modèle quantifié en local (vLLM / Ollama sur GPU dédié) avec routage multi-fournisseurs et circuit-breaker.
