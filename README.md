# Fièvre Grise — Simulation Multi-Agents du Village de Corvale

> **Binôme (5A IABD — Mondes Vivants)** : **KOFFI Pierre-Claver Olivier** & **MADZAMFOUNA Destiné**  
> **Vidéo de démonstration (scénario complet dans Godot 3D)** : [Regarder la vidéo sur Google Drive](https://drive.google.com/drive/folders/111HRs-6GfcLVOuRVOsVFe5JUZpGAZybJ?usp=sharing)

Projet 5A IABD (*Mondes Vivants*) : simulation temps réel et reproductible d'une épidémie de fièvre grise dans le village fictif de **Corvale** (Quartier Nord proche du dispensaire vs Quartier Sud / Quartier Bas proche du puits), combinant **agents LLM multi-fournisseurs**, **agents à règles**, **RAG local filtré temporellement**, **Apache Kafka**, **persistance analytique SQLite** et **observateur 3D Godot**.

### Index des livrables du dépôt
- **Schéma d'architecture & 4 couches de stockage** : [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md)
- **Contrat d'événements Kafka (6 topics, enveloppe v1.1, DLQ)** : [`docs/CONTRAT_EVENEMENTS.md`](docs/CONTRAT_EVENEMENTS.md) (et protocole WebSocket Godot : [`fievre-grise-godot-3d/PROTOCOL.md`](fievre-grise-godot-3d/PROTOCOL.md))
- **Rapport technique & justification des choix** : [`docs/RAPPORT_HYBRIDE_FIEVRE_GRISE.md`](docs/RAPPORT_HYBRIDE_FIEVRE_GRISE.md)
- **Corpus fictif daté (18 documents, 5 sources)** : [`fievre-grise-docker/data/corpus_corvale.json`](fievre-grise-docker/data/corpus_corvale.json)
- **Runs enregistrés & rejouables sans appel LLM** : [`fievre-grise-docker/data/corvale_history.db`](fievre-grise-docker/data/corvale_history.db)
- **Résultats d'analyse (CSV, 4 graphiques SVG, rapport auto)** : [`fievre-grise-docker/data/analyse/rapport_analyse.md`](fievre-grise-docker/data/analyse/rapport_analyse.md)

---

## 1. Architecture en 4 couches (F3)

```mermaid
flowchart LR
    GODOT["Godot 3D<br/>(Observateur)"] <-->|"WebSocket :8000/ws"| ENGINE["Moteur Python<br/>engine.py (RAM)"]
    ENGINE <-->|"BM25 + filtre C6"| RAG[("RAG JSON<br/>corpus_corvale.json<br/>rag_memory.json")]
    ENGINE <-->|"HTTPS JSON"| LLM["APIs LLM<br/>Gemini & Groq"]
    ENGINE -->|"Contrat v1.1<br/>(event_schema.py)"| KAFKA["Apache Kafka (KRaft)<br/>5 topics métier + fievre.dlq"]
    KAFKA -->|"kafka_to_sqlite.py"| SQLITE[("SQLite<br/>corvale_history.db")]
    SQLITE -->|"Rejeu 0 LLM (E3)"| ENGINE
    KAFKA -->|"Inspection live"| KUI["Kafka UI :8080"]
    SQLITE -->|"consumer_analyse.py"| OUT["CSV + SVG + Rapport"]
```

| Couche | Technologie | Rôle exact | Justification |
|---|---|---|---|
| **Flux d'événements** | **Apache Kafka** (KRaft, 6 topics : `epidemiologie`, `deplacements`, `dialogues`, `llm`, `metriques`, `dlq`) + **Kafka UI** | Transport asynchrone découplé, ordre garanti par `agent_id`, contrat v1.1 + Dead Letter Queue (`fievre.dlq`) | Découplage producteur/consommateurs, auditabilité en direct |
| **État courant du monde** | **RAM** (`engine.py` FastAPI + WebSocket `ws://127.0.0.1:8000/ws`) | Boucle SEIRD, déplacements, économie des commerçants, synchronisation Godot | Latence `< 1 ms`, éphémère par run |
| **Historique analytique & Rejeu** | **SQLite** (`data/corvale_history.db`, alimenté par `kafka_to_sqlite.py`) | Tables `runs`, `events`, `tick_metrics`, `llm_decisions`, `rag_retrievals`, `snapshots` (zlib) | Zéro serveur lourd, requêtes SQL multi-runs (F5), traçabilité brute (F6), rejeu sans LLM (E3) |
| **Base de connaissances (RAG)** | **JSON + BM25 local** (`data/corpus_corvale.json` + `data/rag_memory.json`) | 18 documents datés sur les 5 sources du sujet + mémoire épisodique par agent, filtrage temporel strict `C6` | `< 5 ms`, 0 GPU, 0 appel API, scores BM25 auditables (F2) |

*(Schéma complet et diagramme de séquence Sync/Async dans [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).)*

---

## 2. Lancer la simulation sur une autre machine

### Prérequis
- **Docker Desktop** (ou Docker Engine + Compose v2) démarré
- **Godot 4.3+** (testé avec Godot 4.3–4.7) pour la visualisation 3D
- *(Optionnel — uniquement pour le mode LLM en direct)* : clés API gratuites **Google AI Studio** (`GEMINI_API_KEY`) et **Groq** (`GROQ_API_KEY`). **Aucune clé API n'est requise** pour le mode **Rejeu sans LLM** ni pour le mode **Baseline (règles)**.

### Étapes de lancement

1. **Créer le fichier `.env`** à partir du modèle :
   ```powershell
   # Windows PowerShell (ou cp sous Linux/macOS)
   Copy-Item fievre-grise-docker\.env.example fievre-grise-docker\.env
   ```
   Ouvrir `fievre-grise-docker/.env` et renseigner `GEMINI_API_KEY` et `GROQ_API_KEY` *(ou laisser les valeurs par défaut si vous lancez uniquement un **Rejeu** ou une **Baseline** avec `BASELINE_NO_LLM=1`)*.

2. **Démarrer la stack Docker (Kafka + Kafka UI + Moteur Python)** :
   ```powershell
   cd fievre-grise-docker
   docker compose up --build -d
   ```
   Attendre ~20 s que Kafka soit `healthy` (vérifiable avec `docker compose ps` ou `GET http://localhost:8000/health`).

3. **Lancer la visualisation 3D Godot** :
   - Ouvrir `fievre-grise-godot-3d/project.godot` dans **Godot 4.3+** et appuyer sur **F5**.
   - Godot se connecte automatiquement en mode `live` à `ws://127.0.0.1:8000/ws`.

4. **Interfaces et vérification** :
   - **Kafka UI** : http://localhost:8080 (6 topics `fievre.*` dont `fievre.dlq`)
   - **Santé & statut Kafka/DLQ** : `GET http://localhost:8000/health`
   - **Preuve live DLQ (F4)** : `POST http://localhost:8000/test/dlq` (injecte volontairement une transition invalide `S -> ZOMBIE`, isolée dans `fievre.dlq`)
   - **Runs enregistrés & rejouables** : `GET http://localhost:8000/runs?replayable=true`
   - **Comparaison SQL multi-runs (F5)** : `GET http://localhost:8000/runs/compare`
   - **Remontée aux événements bruts Kafka (F6)** : `GET http://localhost:8000/runs/{run_id}/trace`

### Rejouer un run enregistré sans appel LLM (0 clé API, 0 token)
1. Démarrer la stack Docker avec `.env` copié depuis `.env.example` (pas besoin de renseigner de vraies clés API ; vous pouvez optionnellement mettre `BASELINE_NO_LLM=1` dans `.env` pour éviter tout appel réseau avant le clic).
2. Ouvrir Godot (**F5**) et cliquer sur le bouton **`Rejeu : non`** dans la barre d'outils : le moteur lit les snapshots compressés de `fievre-grise-docker/data/corvale_history.db` et rejoue le run à l'identique sans aucun appel LLM.
3. Pour rejouer un `run_id` spécifique via WebSocket, envoyer `{"cmd": "start_replay", "run_id": "<run_id>"}` (liste des `run_id` disponible sur `GET http://localhost:8000/runs?replayable=true`).

---

## 3. Paramétrage : nombre d'agents, mode d'exécution et modèles

Tous les paramètres se configurent dans `fievre-grise-docker/.env` (puis `docker compose up -d --force-recreate engine`), et les principaux modes peuvent aussi être basculés **en direct depuis la barre d'outils Godot** ou par variable d'environnement :

### Nombre d'agents
| Variable `.env` | Défaut | Description |
|---|---:|---|
| `N_AGENTS` | `12` | Nombre d'habitants **adultes** pilotés par LLM (ou règles en baseline). Des **enfants** pilotés par règles (`0` token, couplés à leurs parents) sont automatiquement ajoutés (4 enfants par défaut → **16 habitants** au total). |
| `SEED` | `42` | Graine pseudo-aléatoire pour la reproductibilité (placement, patients zéro, contagions). |

### Mode d'exécution (synchrone / asynchrone / baseline)
| Variable `.env` | Valeurs | Description |
|---|---|---|
| `EXEC_MODE` | `async` (défaut) \| `sync` | `async` : le monde avance en temps réel pendant les appels LLM (latences réelles mesurées via `sim_lag_sec`).<br/>`sync` : **barrière synchrone (C4)** — l'horloge simulée se fige jusqu'à réception des décisions de tous les adultes (`sim_lag_sec = 0,00 s`). Aussi basculable en direct via le bouton **`Exec : Async / Sync`** dans Godot. |
| `SYNC_EVERY_SIM_SEC` | `45` | Intervalle simulé (en secondes) entre deux barrières synchrones en mode `sync`. |
| `SYNC_TIMEOUT_SEC` | `60` | Délai maximal d'attente par barrière synchrone avant de poursuivre. |
| `BASELINE_NO_LLM` | `0` (défaut) \| `1` | `0` = agents hybrides (LLM + enfants à règles) ; `1` = baseline 100 % règles (`0` appel API, `0` token). Aussi basculable via **`Mode : LLM / Baseline`** dans Godot. |
| `MERCHANT_AID` | `0` (défaut) \| `1` | Active l'indemnité municipale aux commerçants qui ferment leur étal. Aussi basculable en direct via **`Aide comm.`** dans Godot. |

### Choix des modèles et répartition par rôle
| Variable `.env` | Défaut | Rôle / portée |
|---|---|---|
| `MODEL_GEMINI` | `gemini-flash-lite-latest` | Modèle du cerveau `gemini` (commerçants, soignantes, charismatiques) via `GEMINI_BASE_URL`. |
| `MODEL_GROQ` | `openai/gpt-oss-20b` | Modèle du cerveau `groq` (ouvriers, parents, aînés) via `GROQ_BASE_URL`. |
| `MODEL_REASONING` | `openai/gpt-oss-120b` | Modèle de raisonnement affecté à l'agent pivot (`Agent 07`) lorsque `USE_REASONING=1` (fournisseur choisi via `BRAIN_REASONING_PROVIDER=groq\|gemini`). |
| `USE_REASONING` | `1` | `1` = active le cerveau `reasoning` sur l'agent pivot ; `0` = tous les rôles restent sur `gemini` / `groq`. |
| `BRAIN_ALL` | *(vide)* | Permet de forcer **tous** les adultes sur un seul cerveau (`gemini`, `groq` ou `reasoning`) pour le benchmark sobriété (E5). |

**Exemple de changement de configuration (`.env` puis recréation du conteneur `engine`) :**
```powershell
cd fievre-grise-docker

# 1) Modifier N_AGENTS, EXEC_MODE, MODEL_GEMINI, MODEL_GROQ, MODEL_REASONING ou BRAIN_ALL dans .env
#    (ou surcharger ponctuellement EXEC_MODE en ligne de commande :)
$env:EXEC_MODE="sync"; docker compose up -d --force-recreate engine

# 2) Revenir à la valeur définie dans .env :
Remove-Item Env:EXEC_MODE -ErrorAction SilentlyContinue
docker compose up -d --force-recreate engine
```

---

## 4. Campagnes expérimentales & analyse automatique

Depuis `fievre-grise-docker` (une fois la stack démarrée) :

```powershell
# Campagne Baseline (5 graines, sans et avec aide aux commerçants)
docker compose exec engine python run_experiments.py --configs baseline,baseline_aid --seeds 42,43,44,45,46 --ticks 360

# Campagne Multi-LLM (Async, Aide commerçants, Sync C4/C5, Tout-grand-modèle E5)
docker compose exec engine python run_experiments.py --configs llm_async,llm_async_aid,llm_sync,all_reasoning --seeds 42,43,44,45,46 --ticks 180

# Génération automatique des CSV, graphiques SVG et du rapport Markdown (data/analyse/)
docker compose exec engine python consumer_analyse.py
```

Les sorties sont générées dans `fievre-grise-docker/data/analyse/` (`rapport_analyse.md`, 4 fichiers `.csv`, 4 graphiques vectoriels `.svg`).

---

## 5. Structure du projet

```text
fievre-grise-FINAL/
├── .gitignore
├── README.md
├── docs/
│   ├── ARCHITECTURE.md                   # Schéma Mermaid, 4 couches F3, flux Sync/Async
│   ├── CONTRAT_EVENEMENTS.md             # Contrat Kafka v1.1 : 6 topics, schémas & DLQ
│   ├── RAPPORT_HYBRIDE_FIEVRE_GRISE.md   # Rapport technique, choix, mesures & limites
│   └── PREPARATION_SOUTENANCE_JURY.md    # Déroulé démo & préparation questions jury
├── fievre-grise-docker/
│   ├── docker-compose.yml                # Apache Kafka KRaft + Kafka UI + moteur Python
│   ├── .env.example                      # Modèle de configuration (clés, agents, modes, modèles)
│   ├── data/
│   │   ├── corpus_corvale.json           # 18 documents fictifs datés (5 sources)
│   │   ├── corvale_history.db            # Base SQLite (historique + snapshots rejeu 0 LLM)
│   │   └── analyse/                      # CSV, 4 graphiques SVG, rapport_analyse.md
│   └── moteur/
│       ├── Dockerfile
│       ├── requirements.txt
│       ├── engine.py                     # Moteur SEIRD + LLM + Sync/Async + WS/HTTP
│       ├── event_schema.py               # Contrat v1.1 + validateur strict + DLQ (F4)
│       ├── rag_memory.py                 # RAG BM25 2 couches + garde-fou C6 + audit F2
│       ├── history_store.py              # Persistance SQLite F3/F5/F6/E3
│       ├── kafka_to_sqlite.py            # Consommateur Kafka -> SQLite
│       ├── run_experiments.py            # Campagnes reproductibles multi-seeds
│       └── consumer_analyse.py           # Export CSV + SVG + rapport Markdown
└── fievre-grise-godot-3d/
    ├── project.godot
    ├── README.md                         # Guide rapide observateur Godot 3D
    ├── PROTOCOL.md                       # Protocole WebSocket moteur <-> Godot
    ├── main.gd                           # HUD, inspecteur, contrôles Sync/Async/Aide/Rejeu
    ├── world3d.gd                        # Corvale 3D (12 maisons Nord/Sud, étals, enfants)
    ├── curve_view.gd                     # Courbes SEIRD + SIR théorique
    ├── net_client.gd                     # Client WebSocket
    └── mock_engine.gd                    # Moteur factice hors-ligne
```
