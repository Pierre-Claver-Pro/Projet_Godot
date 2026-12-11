# Fièvre Grise — Observateur 3D Godot (Corvale)

## Lancer l'observateur
1. Installer **Godot 4.3+** (testé en 4.7).
2. Démarrer le backend Docker depuis `../fievre-grise-docker` (`docker compose up --build -d`).
3. Ouvrir ce dossier (`project.godot`) dans Godot et lancer avec **F5**.
4. **Source `live` par défaut** : Godot se connecte automatiquement au moteur Python (`ws://127.0.0.1:8000/ws`). Le bouton **`Source`** permet de basculer vers `mock` (`mock_engine.gd`, simulateur local hors-ligne sans LLM ni Kafka) si besoin.

## Contrôles & barre d'outils
- **Caméra** : clic gauche = inspecter un habitant · clic droit + glisser = pivoter · molette = zoom · clic milieu + glisser ou ZQSD (WASD) = déplacer.
- **Mode : LLM / Baseline** : bascule entre agents hybrides (LLM + enfants à règles) et baseline sans LLM (0 token).
- **Exec : Async / Sync** : bascule entre exécution asynchrone (latences réelles) et barrière synchrone (C4).
- **Aide comm. : non / OUI** : active/désactive l'indemnité municipale aux commerçants.
- **Rejeu : non / Quitter rejeu** : rejoue un run enregistré dans SQLite à l'identique (**0 appel LLM**, E3).
- **Injecter rumeur / Message officiel** : leviers scénaristiques en direct.

## Fichiers
- `main.gd` : HUD, métriques temps réel (tokens, Kafka/DLQ, récit dominant, polarisation Nord/Sud, RAG C6), inspecteur d'agent, contrôles.
- `world3d.gd` : village 3D de Corvale (6 maisons accessibles Quartier Nord + 6 Quartier Sud reliées 1-à-1 aux foyers, marché avec étals `OUVERT`/`FERMÉ`, dispensaire, école, atelier, puits), animations, bulles et arcs de dialogue.
- `curve_view.gd` : courbes SEIRD + confinés + courbe SIR théorique de référence.
- `net_client.gd` : client WebSocket (`state` et `runs_list`).
- `mock_engine.gd` : faux moteur local de test hors-ligne.
