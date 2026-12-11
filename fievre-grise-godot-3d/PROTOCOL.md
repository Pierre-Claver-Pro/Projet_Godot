# Protocole moteur -> Godot (version temps réel)

Le moteur envoie un état JSON **toutes les secondes** (`TICK_SEC`), sur `ws://127.0.0.1:8000/ws`.
Il n'y a plus de tours : les LLM réfléchissent en tâche de fond et le monde avance sans les attendre.

```json
{
  "type": "state",
  "day": 3,
  "phase": "matin",
  "clock": "09:35",
  "tick": 412,
  "messages_total": 120,
  "thinking": 3,
  "ref": {"S": 7.1, "E": 0.4, "I": 2.2, "R": 2.1, "D": 0.2},
  "agents": [
    {
      "id": 1,
      "name": "Agent 01",
      "role": "commerçant",
      "place": "marche",
      "house": 1,
      "health": "S",
      "rumor": false,
      "belief": "doute",
      "intention": "aller à marche · plan : marche > puits > maison",
      "plan": ["marche", "puits", "maison"],
      "thinking": false,
      "reasoning": "texte libre produit par le LLM",
      "memory": ["J3 09:10 · écoute Agent 08 : « ... »"],
      "recalled": ["souvenir retrouvé par le RAG [pertinence 0.80]"]
    }
  ],
  "messages": [
    {"from": 1, "to": 8, "text": "...", "rumor": true}
  ]
}
```

Valeurs
- `place` : nord, sud, maison, marche, dispensaire, ecole, puits, atelier
- `house` : numéro de la maison de l'habitant (0 à 3). À la maison, la contagion ne touche que le même foyer.
- `phase` : matin, après-midi, soir, nuit (la nuit, tout le monde rentre)
- `health` : S, E, I, R, D
- `plan` : étapes restantes de son programme (le LLM en renvoie 2 à 4)
- `thinking` (habitant) : son LLM est en train de réfléchir (Godot affiche « … »)
- `thinking` (racine) : nombre de réflexions LLM en cours
- `ref` : courbe SEIR de référence (mêmes paramètres de maladie, contacts constants)
- `tick` = 0 : nouvelle simulation, Godot remet les courbes à zéro
- `messages` : messages échangés depuis l'état précédent (phrases LLM et bavardages sans LLM)

Godot ne reçoit pas de coordonnées : il choisit lui-même un point dans le lieu
(souvent à l'intérieur pour l'école, l'atelier, le dispensaire et les maisons), passe par les portes,
et anime la promenade et les conversations entre deux états.

# Commandes Godot -> moteur

```json
{"cmd": "pause", "value": true}
{"cmd": "restart"}
{"cmd": "speed", "value": 2}
{"cmd": "inject_rumor", "text": "l'eau du puits du quartier bas est contaminée"}
{"cmd": "official", "text": "la fièvre passe par les contacts rapprochés"}
```
