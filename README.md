# Fièvre Grise — Simulation Multi-Agents du Village de Corvale

Projet 5A IABD (*Mondes Vivants*) : simulation temps réel et reproductible d'une épidémie de fièvre grise dans le village fictif de **Corvale** (Quartier Nord proche du dispensaire vs Quartier Sud / Quartier Bas proche du puits), combinant **agents LLM multi-fournisseurs**, **agents à règles**, **RAG local filtré temporellement**, **Apache Kafka**, **persistance analytique SQLite** et **observateur 3D Godot**.

---

## 1. Architecture en 4 couches (F3)

| Couche | Technologie | Rôle exact | Justification |
|---|---|---|---|
| **Flux d'événements** | **Apache Kafka** (KRaft, 6 topics : `epidemiologie`, `deplacements`, `dialogues`, `llm`, `metriques`, `dlq`) + **Kafka UI** | Transport asynchrone découplé, ordre garanti par `agent_id`, contrat v1.1 + Dead Letter Queue (`fievre.dlq`) | Découplage producteur/consommateurs, auditabilité en direct |
| **État courant du monde** | **RAM** (`engine.py` FastAPI + WebSocket `ws://127.0.0.1:8000/ws`) | Boucle SEIRD, déplacements, économie des commerçants, synchronisation Godot | Latence `< 1 ms`, éphémère par run |
| **Historique analytique & Rejeu** | **SQLite** (`data/corvale_history.db`, alimenté par `kafka_to_sqlite.py`) | Tables `runs`, `events`, `tick_metrics`, `llm_decisions`, `rag_retrievals`, `snapshots` (zlib) | Zéro serveur lourd, requêtes SQL multi-runs (F5), traçabilité brute (F6), rejeu sans LLM (E3) |
| **Base de connaissances (RAG)** | **JSON + BM25 local** (`data/corpus_corvale.json` + `data/rag_memory.json`) | 18 documents datés sur les 5 sources du sujet + mémoire épisodique par agent, filtrage temporel strict `C6` | `< 5 ms`, 0 GPU, 0 appel API, scores BM25 auditables (F2) |

---

## 2. Démarrage rapide

### Prérequis
- **Docker Desktop** démarré
- **Godot 4.3+** (pour la vue 3D)

### Étapes
1. Copier `fievre-grise-docker/.env.example` en `fievre-grise-docker/.env` et renseigner `GEMINI_API_KEY` et `GROQ_API_KEY`.
2. Lancer la stack Docker :
   ```powershell
   cd .\fievre-grise-docker\
   docker compose up --build -d
   ```
3. Vérifier l'état du moteur et des interfaces :
   - **Godot 3D** : ouvrir `fievre-grise-godot-3d/project.godot` et appuyer sur **F5** (connecté automatiquement à `ws://127.0.0.1:8000/ws`).
   - **Kafka UI** : http://localhost:8080 (6 topics `fievre.*` dont `fievre.dlq`).
   - **Santé & API analytique** :
     - `GET http://localhost:8000/health` (statut Kafka, DLQ, SQLite)
     - `POST http://localhost:8000/test/dlq` (preuve en direct de validation F4 + routage `fievre.dlq`)
     - `GET http://localhost:8000/runs` (runs enregistrés & rejouables)
     - `GET http://localhost:8000/runs/compare` (comparaison SQL multi-runs, F5)
     - `GET http://localhost:8000/runs/{run_id}/trace` (remontée aux événements bruts Kafka, F6)

---

## 3. Campagnes expérimentales & analyse automatique

Depuis `fievre-grise-docker` :

```powershell
# Campagne Baseline (5 graines, sans et avec aide aux commerçants)
docker compose exec engine python run_experiments.py --configs baseline,baseline_aid --seeds 42,43,44,45,46 --ticks 360

# Campagne Multi-LLM (Async, Aide commerçants, Sync C4/C5, Tout-grand-modèle E5)
docker compose exec engine python run_experiments.py --configs llm_async,llm_async_aid,llm_sync,all_reasoning --seeds 42,43,44,45,46 --ticks 180

# Génération automatique des CSV, graphiques SVG et du rapport Markdown (data/analyse/)
docker compose exec engine python consumer_analyse.py
```

Les livrables d'analyse sont écrits dans `fievre-grise-docker/data/analyse/` (`rapport_analyse.md`, 4 fichiers `.csv`, 4 graphiques vectoriels `.svg`).

---

## 4. Structure du projet

```text
fievre-grise-FINAL/
├── .gitignore
├── README.md
├── docs/
│   ├── RAPPORT_HYBRIDE_FIEVRE_GRISE.md
│   └── PREPARATION_SOUTENANCE_JURY.md
├── fievre-grise-docker/
│   ├── docker-compose.yml
│   ├── .env.example
│   ├── data/
│   │   ├── corpus_corvale.json       # 18 documents fictifs datés (5 sources)
│   │   ├── corvale_history.db        # Base SQLite (historique + snapshots rejeu)
│   │   └── analyse/                  # CSV, graphiques SVG, rapport_analyse.md
│   └── moteur/
│       ├── Dockerfile
│       ├── requirements.txt
│       ├── engine.py                 # Moteur SEIRD + LLM + Sync/Async + WS/HTTP
│       ├── event_schema.py           # Contrat v1.1 + validateur strict + DLQ (F4)
│       ├── rag_memory.py             # RAG BM25 2 couches + garde-fou C6 + audit F2
│       ├── history_store.py          # Persistance SQLite F3/F5/F6/E3
│       ├── kafka_to_sqlite.py        # Consommateur Kafka -> SQLite
│       ├── run_experiments.py        # Campagnes reproductibles multi-seeds
│       └── consumer_analyse.py       # Export CSV + SVG + rapport Markdown
└── fievre-grise-godot-3d/
    ├── project.godot
    ├── main.gd                       # HUD, inspecteur, contrôles Sync/Async/Aide/Rejeu
    ├── world3d.gd                    # Corvale 3D (12 maisons Nord/Sud, étals, enfants)
    ├── curve_view.gd                 # Courbes SEIRD + SIR théorique
    ├── net_client.gd                 # Client WebSocket
    └── mock_engine.gd                # Moteur factice hors-ligne
```
