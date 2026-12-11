# Préparation Soutenance & Réponses aux 6 Questions du Jury — Fièvre Grise

## 1. Déroulé de démonstration (5 minutes chrono)

1. **Ouverture (30 s)** : montrer la scène 3D de **Corvale** dans Godot (`F5`) — pointer les **6 maisons du Quartier Nord** (toits bleus, proches du Dispensaire), les **6 maisons du Quartier Sud** (toits ocre, proches du puits), les **enfants cyan** à l'école et les **étals du Marché** (`ÉTAL A01 · OUVERT`).
2. **Inspection d'un dilemme métier (1 min)** : cliquer sur un **commerçant** au marché (ex. `Agent 01`) → montrer dans le panneau droit sa **trésorerie en jours**, son **camp narratif**, son **cerveau LLM**, son **raisonnement en français** et ses **documents RAG rappelés** (`[COR-DISP-01]`, `[COR-RUM-01]`). Cliquer sur **`Aide comm.`** et **`Injecter rumeur`**.
3. **Architecture temps réel & résilience (1 min)** : ouvrir **Kafka UI** (`http://localhost:8080`) → montrer les 6 topics (`epidemiologie`, `deplacements`, `dialogues`, `llm` avec `rag_hits` et `sim_lag_sec`, `metriques`, et **`fievre.dlq`**). Lancer `POST http://localhost:8000/test/dlq` pour prouver qu'un message corrompu est isolé sans planter le moteur.
4. **Sync vs Async & Baseline (1 min)** : basculer **`Exec : Async` → `Exec : Sync`** pour montrer la barrière `SYNC BARRIÈRE (x/12)` (`lag = 0,0 s`), puis **`Mode : LLM` → `Baseline`** (`0 token`, perte des arbitrages sémantiques).
5. **Filet de sécurité & Reproductibilité E3 (1 min)** : cliquer sur **`Rejeu : non`** → la simulation repart au tick 0 depuis `data/corvale_history.db` avec **0 appel API**. *(Si une API tombe le jour J, passer immédiatement en mode Rejeu !)*
6. **Chiffres & audit RAG (30 s)** : ouvrir `data/analyse/rapport_analyse.md` et les 4 SVG (`courbes_seird_comparaison.svg`, `emergence_recits_polarisation.svg`, `sobriete_tokens_latence.svg`, `audit_rag_sources.svg`).

---

## 2. Réponses préparées aux 6 questions pièges du jury

### Question 1 — « Qu'est-ce qui disparaît réellement des courbes et de l'écran quand on coupe les LLM (Baseline) ? »
- **Sur les chiffres** : en `baseline`, les agents suivent des seuils mécaniques (`confinement` monte mécaniquement à 45,5 % et l'adhésion sanitaire au Nord saute à 77 % dès l'annonce officielle ; les commerçants ferment mécaniquement dès `belief=2`).
- **Ce qui disparaît** :
  1. Les **arbitrages situés** : un commerçant LLM négocie son dilemme loyer/risque (*« Je reste ouvert tant que la mairie aide, mais je me méfie de cette eau »*).
  2. La **résistance narrative argumentée** : au Quartier Sud, les LLM s'appuient sur l'archive ancienne (`COR-ARCH-01`) pour rejeter rationnellement le bulletin du dispensaire.
  3. Le **couplage nuancé parent → enfants** : le parent LLM décide de garder ses enfants à la maison (`keep_kids_home=true`) en réaction à la rumeur ou aux décès, et pas seulement sur un compteur binaire.

### Question 2 — « Comment distinguez-vous une vraie émergence d'un contexte commun d'un simple biais du même modèle LLM ? »
- **Réponse architecturale** : nous utilisons une architecture **multi-modèles / multi-fournisseurs** (Gemini Flash Lite + modèles ouverts Gemma/Groq GPT-OSS 20B & 120B).
- **Preuve observable** :
  1. Deux modèles de familles différentes (`gemini-flash-lite-latest` et `gemma-4-26b-a4b-it` / `gpt-oss-20b`) exposés aux **mêmes événements de Corvale** (rumeur du puits + bulletin officiel + décès) convergent vers une **polarisation Nord vs Sud** (Nord → `sanitaire`, Sud → `rumeur` / `deni`), preuve que la dynamique vient du **contexte spatial, social et RAG partagé**, pas d'un tic de rédaction d'un seul modèle.
  2. Inversement, sur un même modèle (`gemini-flash-lite-latest`), `Agent 11` (soignante Nord) adopte `sanitaire` pendant qu'`Agent 12` (charismatique Sud) adopte `rumeur` au **même tick 80**, uniquement par différence de rôle, quartier et documents RAG retrouvés.

### Question 3 — « Si on passe à 10× plus d'agents (160 habitants), qu'est-ce qui tient et qu'est-ce qui casse ? »
- **Ce qui tient** :
  - Le moteur SEIRD Python (`O(N)` par lieu, `< 5 ms/tick`).
  - **Apache Kafka** (partitionné par `agent_id`, conçu pour des dizaines de milliers d'événements/s).
  - **SQLite** (avec commits groupés par batch) et le **RAG BM25 local** (`< 5 ms`, 0 appel API).
  - Le rendu voxel **Godot 3D** (160 meshes simples tournent à 60 FPS).
- **Ce qui casse en premier** :
  - Les **quotas API gratuits (RPM/TPM)** si 120 adultes appellent le cloud individuellement (déjà visible sur `gemini-3-flash-preview` en `429`).
  - La **barrière synchrone (`EXEC_MODE=sync`)** qui attend le plus lent des 120 appels.
- **Solutions concrètes** : augmenter la part d'agents à règles / archétypes (ex. 80 % règles couplés à 20 % agents LLM pivots), faire du *batching* (plusieurs agents dans un appel), ou servir un petit modèle quantifié en local (Ollama/vLLM).

### Question 4 — « Pourquoi cette architecture de stockage en 4 couches (et pas tout dans PostgreSQL ou tout dans JSON) ? »
- **Principe F3 (un outil par profil d'accès)** :
  - **Kafka** gère le **flux temps réel découplé** (fort débit, relecture par plusieurs consommateurs sans ralentir `engine.py`, DLQ isolée). Un fichier JSON ne supporte pas le streaming multi-consommateurs.
  - **RAM** gère l'**état courant** (`< 1 ms` pour la boucle SEIRD et Godot). Interroger une BDD SQL à chaque frame ralentirait inutilement la simulation.
  - **SQLite** gère l'**historique analytique & le rejeu** (requêtes `GROUP BY` multi-runs F5, jointures d'audit F6, snapshots compressés E3) sans consommer la RAM d'un serveur Postgres sur un portable 16 Go.
  - **JSON + BM25** gère le **corpus RAG versionné** (18 documents + mémoire épisodique, `< 5 ms`, 100 % lisible, 0 dépendance vectorielle lourde).

### Question 5 — « Montrez-nous une récupération RAG pertinente et une récupération trompeuse, et comment vous évitez les fuites du futur. »
- **Anti-fuite du futur (C6)** : chaque document dans `corpus_corvale.json` porte `(published_day, published_hour)`. `RagMemory.search()` filtre strictement `published <= horloge_simulée` avant tout calcul BM25 et comptabilise les violations → **`0` violation C6** vérifiée dans `audit_rag_f2.csv`.
- **Exemple pertinent (tracé dans SQLite)** : `Agent 11` (soignante Nord, J1 tick 80) retrouve `COR-DISP-01` → reste au dispensaire et adopte le camp **`sanitaire`**.
- **Exemple trompeur (tracé dans SQLite)** : `Agent 12` (charismatique Sud, J1 tick 80) retrouve l'archive vieille de 20 ans `COR-ARCH-01` (*la fièvre des marais près du puits*) + `COR-RUM-01` au lieu du bulletin sanitaire → conclut que le dispensaire ment et adopte le camp **`rumeur`**. C'est réaliste et démontre que le RAG influence réellement le comportement émergent (et pas juste un prompt décoratif).

### Question 6 — « Pourquoi avoir implémenté à la fois un mode Synchrone et un mode Asynchrone, et qu'avez-vous observé ? »
- **Mode Synchrone (`EXEC_MODE=sync`, C4)** : fige l'horloge simulée à chaque barrière jusqu'à ce que tous les adultes LLM aient décidé. Avantage : **rigueur causale parfaite** (`sim_lag_sec = 0,00 s`, tous les agents décident sur le même état du monde). Inconvénient mesuré : **~9,5× plus lent en temps réel** (`499 s` pour 3 barrières vs `52 s` en async) et plus sensible aux `429` / timeouts.
- **Mode Asynchrone (`EXEC_MODE=async`)** : la simulation reste fluide en temps réel pour la démo Godot et tolère les latences variables de Gemini et Groq, mais introduit un **décalage simulé** (`1,56 s` à `6,60 s`) où le monde a légèrement évolué pendant que l'agent réfléchissait.
- **Conclusion** : `async` est idéal pour l'observation temps réel interactive, `sync` pour des comparaisons scientifiques strictes à pas synchronisés — d'où l'intérêt de pouvoir sélectionner les deux au lancement et de tracer `sim_time_emitted` vs `sim_time_processed` dans Kafka.

---

## 3. Check-list finale avant rendu / archive ZIP

- [ ] Vérifier que `.env` (contenant les vraies clés API) est **exclu** du ZIP/dépôt Git (`.gitignore` est en place ; seul `.env.example` doit être partagé).
- [ ] Régénérer les clés API Gemini et Groq après partage éventuel d'une ancienne archive.
- [ ] (Optionnel recommandé) Coller une nouvelle `GROQ_API_KEY` dans `.env`, relancer 5 graines LLM (`run_experiments.py`) + `consumer_analyse.py` pour enrichir les tableaux de `RAPPORT_HYBRIDE_FIEVRE_GRISE.md`.
- [ ] Faire 3–4 captures d'écran Godot (vue globale Nord/Sud, inspecteur commerçant + RAG, mode Sync barrière, mode Rejeu 0 LLM) et les insérer dans le rapport final.
