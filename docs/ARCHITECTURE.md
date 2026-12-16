# Architecture du système — Fièvre Grise (Corvale)

Ce document décrit l'architecture complète de la simulation multi-agents **Fièvre Grise** : ses composants applicatifs, les flux d'événements temps réel et analytiques, ainsi que la séparation des 4 couches de stockage (exigence F3).

---

## 1. Vue d'ensemble (composants, flux d'événements et stockage)

```mermaid
flowchart TB
    subgraph CLIENT["Observateur 3D (Machine hôte)"]
        GODOT["Godot 4.3+ (fievre-grise-godot-3d)<br/>world3d.gd · main.gd · curve_view.gd · net_client.gd"]
        KAFKAUI["Kafka UI (http://localhost:8080)<br/>Inspection des 6 topics & DLQ"]
    end

    subgraph DOCKER["Stack Docker Compose (fievre-grise-docker)"]
        subgraph ENGINE["Conteneur engine (FastAPI + Python asyncio · port 8000)"]
            SIM["Moteur SEIRD & Économie (engine.py)<br/>État courant en RAM (< 1 ms)<br/>Modes LLM / Baseline · Async / Sync · Rejeu"]
            RAG["RAG local 2 couches (rag_memory.py)<br/>BM25 + Garde-fou temporel C6 (< 5 ms)"]
            VAL["Validateur contrat v1.1 (event_schema.py)<br/>Validation stricte + routage DLQ"]
            SINK["Consommateur Kafka -> SQLite<br/>(kafka_to_sqlite.py, déduplication offset)"]
            EXP["Campagnes & Analyse<br/>(run_experiments.py · consumer_analyse.py)"]
        end

        subgraph KAFKA["Broker Apache Kafka (KRaft, sans Zookeeper · ports 9092 / 29092)"]
            T_EPI["fievre.epidemiologie"]
            T_DEP["fievre.deplacements"]
            T_DIA["fievre.dialogues"]
            T_LLM["fievre.llm"]
            T_MET["fievre.metriques"]
            T_DLQ["fievre.dlq (Dead Letter Queue)"]
        end

        subgraph STORAGE["Stockage persistant monté (./data -> /app/data)"]
            CORPUS[("corpus_corvale.json<br/>18 documents datés (5 sources)")]
            EPISODIC[("rag_memory.json<br/>Mémoire épisodique par agent")]
            SQLITE[("corvale_history.db (SQLite)<br/>runs · events · tick_metrics<br/>llm_decisions · rag_retrievals · snapshots")]
            ANALYSE[("data/analyse/<br/>CSV · graphiques SVG · rapport_analyse.md")]
        end
    end

    subgraph EXTERNAL["Fournisseurs LLM externes (APIs OpenAI-compatibles)"]
        GEMINI["Google Gemini API<br/>gemini-flash-lite-latest (fallback gemma-4)"]
        GROQ["Groq API<br/>gpt-oss-20b · gpt-oss-120b (reasoning)"]
    end

    %% Flux Observateur <-> Moteur
    GODOT <-->|"WebSocket ws://127.0.0.1:8000/ws<br/>(états JSON + commandes live/rejeu)"| SIM
    KAFKAUI -->|"Lecture broker :9092"| KAFKA

    %% Flux Moteur <-> RAG & LLM
    SIM <-->|"Requête BM25 filtrée (day, hour)"| RAG
    RAG --- CORPUS
    RAG --- EPISODIC
    SIM <-->|"Appels async/sync HTTPS (JSON structuré)"| GEMINI
    SIM <-->|"Appels async/sync HTTPS (JSON structuré)"| GROQ

    %% Flux Événementiel Kafka
    SIM -->|"Enveloppes v1.1"| VAL
    VAL -->|"Valide (clé = agent_id)"| T_EPI
    VAL -->|"Valide (clé = agent_id)"| T_DEP
    VAL -->|"Valide (clé = agent_id)"| T_DIA
    VAL -->|"Valide (clé = agent_id)"| T_LLM
    VAL -->|"Valide (clé = global)"| T_MET
    VAL -->|"Violation schéma / JSON malformé / Erreur API"| T_DLQ

    %% Consommation & Persistance
    T_EPI & T_DEP & T_DIA & T_LLM & T_MET & T_DLQ -->|"AIOKafkaConsumer (earliest)"| SINK
    SINK -->|"INSERT OR IGNORE (topic, partition, offset)"| SQLITE
    SIM -->|"Snapshots compressés zlib (E3)"| SQLITE
    SQLITE -->|"Lecture snapshots (Rejeu 0 LLM)"| SIM
    SQLITE -->|"Requêtes SQL F5 / F6 / F2"| EXP
    EXP --> ANALYSE
```

---

## 2. Séparation des 4 couches de stockage (F3)

Chaque couche répond à un profil d'accès distinct afin d'éviter le sous-dimensionnement (tout en JSON) comme le sur-dimensionnement (serveur relationnel lourd pour l'état temps réel) :

| Couche | Support concret | Cycle de vie | Profil d'accès | Rôle dans Corvale |
|---|---|---|---|---|
| **1. Flux d'événements** | **Apache Kafka** (KRaft, volume Docker `kafka_data`, 6 topics, 3 partitions/topic) | Rétention broker | Écriture asynchrone haut débit, fan-out multi-consommateurs, ordre garanti par `agent_id` | Journal immuable de la simulation, découplage moteur/analytique, isolation des anomalies (`fievre.dlq`), supervision live dans Kafka UI |
| **2. État courant du monde** | **RAM Python** (instance `Sim` dans `engine.py`) | Éphémère (par run) | Lecture/écriture `< 1 ms` à chaque tick (1 s) | Boucle SEIRD, positions des 16 habitants, trésorerie des commerçants, file de dialogues, diffusion WebSocket à Godot |
| **3. Historique analytique & Rejeu** | **SQLite** (`fievre-grise-docker/data/corvale_history.db`) | Persistant & versionné | Requêtes SQL agrégées multi-runs (F5), audit d'événements bruts (F6), lecture séquentielle de snapshots compressés zlib (E3) | 6 tables : `runs`, `events`, `tick_metrics`, `llm_decisions`, `rag_retrievals`, `snapshots` |
| **4. Base de connaissances (RAG)** | **JSON + index BM25 en mémoire** (`corpus_corvale.json` + `rag_memory.json`) | Corpus statique daté + mémoire épisodique par run | Recherche plein texte `< 5 ms`, filtrage temporel strict `C6` avant scoring | 18 documents fictifs sur 5 sources + souvenirs épisodiques des agents, scores BM25 auditables (F2), 0 appel API / 0 GPU |

---

## 3. Modes d'exécution : Asynchrone vs Barrière synchrone (C4 / C5)

```mermaid
sequenceDiagram
    participant CLK as Horloge simulée (engine.py)
    participant A1 as Adultes LLM (Gemini / Groq)
    participant KID as Enfants (Règles, 0 token)
    participant G as Godot 3D (WebSocket)

    Note over CLK,G: Mode ASYNCHRONE (EXEC_MODE=async — défaut interactif)
    CLK->>A1: Déclenche réflexion à t_emitted
    loop Chaque seconde (TICK_SEC)
        CLK->>KID: Règles déterministes (couplées parent)
        CLK->>G: Snapshot état (monde continue d'avancer)
    end
    A1-->>CLK: Réponse LLM reçue à t_processed (sim_lag_sec > 0)
    CLK->>CLK: Applique plan, récit, open_shop, keep_kids_home

    Note over CLK,G: Mode SYNCHRONE (EXEC_MODE=sync — barrière C4)
    CLK->>CLK: Fige l'horloge simulée à t_barrier
    CLK->>A1: Lance tous les adultes LLM sur le même état t_barrier
    loop Pendant l'attente des APIs
        CLK->>G: Snapshot partial=true (sync_waiting=true, sync_done/sync_total)
    end
    A1-->>CLK: Toutes les réponses reçues (ou timeout SYNC_TIMEOUT_SEC)
    CLK->>CLK: Applique simultanément (sim_lag_sec = 0.00 s) et reprend l'horloge
```

---

## 4. Interfaces réseau & endpoints

| Service | Adresse locale | Protocole | Usage |
|---|---|---|---|
| **Moteur — Temps réel Godot** | `ws://127.0.0.1:8000/ws` | WebSocket JSON | Diffusion des snapshots (live & rejeu) + commandes (`pause`, `speed`, `inject_rumor`, `official`, `merchant_aid`, `set_baseline`, `set_exec_mode`, `start_replay`, `stop_replay`, `list_runs`, `restart`) |
| **Moteur — API HTTP analytique** | `http://127.0.0.1:8000` | HTTP REST JSON | `GET /health`, `GET /runs`, `GET /runs/compare` (F5), `GET /runs/{run_id}/trace` (F6), `POST /test/dlq` (F4) |
| **Kafka UI** | `http://localhost:8080` | HTTP | Exploration visuelle des 6 topics `fievre.*`, des partitions et de la DLQ |
| **Kafka Broker (externe hôte)** | `localhost:29092` | Kafka TCP | Accès depuis un consommateur local hors Docker (interne conteneurs : `kafka:9092`) |
