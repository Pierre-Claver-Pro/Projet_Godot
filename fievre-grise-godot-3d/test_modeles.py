"""Teste chaque modèle Ollama, UN SEUL À LA FOIS (le modèle est déchargé juste après).
Lancer :  python test_modeles.py
Ajoute un nom en argument pour ne tester que celui-là :  python test_modeles.py mistral
"""
import json
import sys
import time
import urllib.request

OLLAMA = "http://localhost:11434"
MODELES = ["qwen2.5:3b", "mistral", "deepseek-r1:7b"]
PROMPT = ('Tu es un commerçant dans un village où une fièvre se répand. '
          'Réponds uniquement en JSON : {"place": "<marche ou maison>", "say": "<une phrase courte en français>"}')


def interroger(modele: str) -> None:
    r1 = "deepseek" in modele
    corps = {
        "model": modele,
        "stream": False,
        "keep_alive": 0,                      # décharge le modèle tout de suite après
        "messages": [{"role": "user", "content": PROMPT}],
        "options": {"temperature": 0.7, "num_predict": 700 if r1 else 120},
    }
    if not r1:
        corps["format"] = "json"
    req = urllib.request.Request(f"{OLLAMA}/api/chat", data=json.dumps(corps).encode(),
                                 headers={"Content-Type": "application/json"})
    t0 = time.time()
    print(f"\n=== {modele} : envoi de la question (patiente, le 1er chargement est long)...", flush=True)
    try:
        with urllib.request.urlopen(req, timeout=900) as r:
            msg = json.loads(r.read())["message"]
        texte = (msg.get("content") or "").strip()
        if "</think>" in texte:
            texte = texte.split("</think>")[-1].strip()
        print(f"OK en {time.time() - t0:.0f} s")
        print("Réponse :", texte[:400] if texte else "(vide : le modèle a réfléchi sans conclure)")
    except Exception as e:
        print(f"ÉCHEC après {time.time() - t0:.0f} s : {type(e).__name__} {e}")


if __name__ == "__main__":
    choix = sys.argv[1:] or MODELES
    for m in choix:
        interroger(m)
    print("\nTerminé.")