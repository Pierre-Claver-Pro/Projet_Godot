extends Node
## Faux moteur local (sans LLM) : sert uniquement à tester l'interface sans le moteur Python.
## Même format et même rythme que le vrai moteur temps réel (un état par seconde, voir PROTOCOL.md).

signal state_received(state: Dictionary)

const PLACES := ["nord", "sud", "marche", "atelier", "puits", "dispensaire", "ecole", "maison"]
const ROLES := ["commerçant", "ouvrier", "parent", "aîné", "soignante", "charismatique"]
const BELIEFS := ["n'y croit pas", "doute", "y croit"]
const DAY_SEC := 180.0
const LINES := ["Bonjour ! Ça va ?", "Les affaires sont calmes aujourd'hui.", "Grosse journée à l'atelier.",
	"Les enfants sont agités en ce moment.", "Tu as des nouvelles de la famille ?", "Il y a moins de monde au marché."]

var timer := Timer.new()
var rng := RandomNumberGenerator.new()
var agents: Array = []
var t := 0.0
var tick := 0
var msg_total := 0
var rumor_text := "l'eau du puits du quartier bas est contaminée"
var event_seq := 0
var last_event: Dictionary = {}


func _ready() -> void:
	timer.wait_time = 1.0
	timer.timeout.connect(_step)
	add_child(timer)
	_reset()


func start() -> void:
	_reset()
	timer.start()


func stop() -> void:
	timer.stop()


func _reset() -> void:
	rng.seed = 42
	agents.clear()
	t = 0.0
	tick = 0
	msg_total = 0
	event_seq = 0
	last_event = {}
	for i in range(24):
		agents.append({
			"id": i + 1, "name": "Agent %02d" % (i + 1), "role": ROLES[i % ROLES.size()],
			"place": "maison", "health": "S", "rumor": false, "belief": 0, "house": (i + 1) % 4,
			"intention": "se réveiller", "reasoning": "", "memory": [], "plan": [],
			"stay": rng.randf_range(2.0, 14.0), "thinking": false,
		})
	agents[0]["health"] = "I"
	agents[7]["health"] = "I"
	agents[3]["rumor"] = true
	_emit([])


func _phase() -> String:
	var f := fmod(t, DAY_SEC) / DAY_SEC
	if f < 0.35:
		return "matin"
	if f < 0.7:
		return "après-midi"
	if f < 0.85:
		return "soir"
	return "nuit"


func _step() -> void:
	t += 1.0
	tick += 1
	var msgs: Array = []
	var ph := _phase()
	var dtd := 1.0 / DAY_SEC

	# 1. Déplacements (chacun à son rythme)
	for a in agents:
		if a["health"] == "D":
			a["place"] = "maison"
			continue
		a["thinking"] = rng.randf() < 0.05
		if ph == "nuit":
			a["place"] = "maison"
			a["intention"] = "rentrer chez soi (il fait nuit)"
			a["stay"] = t + rng.randf_range(0.0, 20.0)
			continue
		if t < float(a["stay"]):
			continue
		a["stay"] = t + rng.randf_range(12.0, 30.0)
		if (a["health"] == "I" and rng.randf() < 0.6) or (int(a["belief"]) >= 2 and rng.randf() < 0.5) or ph == "soir" and rng.randf() < 0.4:
			a["place"] = "maison"
			a["intention"] = "rester chez soi"
		else:
			a["place"] = _routine(a)
			a["intention"] = "aller à %s" % a["place"]
		a["reasoning"] = "(faux moteur) Je suis %s, crainte %d/2." % [a["role"], int(a["belief"])]
		a["plan"] = [a["place"]]

	# 2. Maladie (taux par jour, comme le vrai moteur)
	var inf_at := {}
	for a in agents:
		if a["health"] == "I" and a["place"] != "maison":
			inf_at[a["place"]] = int(inf_at.get(a["place"], 0)) + 1
	for a in agents:
		match a["health"]:
			"S":
				var n: int = int(inf_at.get(a["place"], 0)) if a["place"] != "maison" else 0
				if n > 0 and rng.randf() < 1.0 - exp(-0.5 * n * dtd):
					a["health"] = "E"
					_remember(a, "contact rapproché à %s" % a["place"])
			"E":
				if rng.randf() < 1.0 - exp(-dtd / 0.55):
					a["health"] = "I"
					a["belief"] = 2
					_remember(a, "a de la fièvre")
			"I":
				if rng.randf() < 1.0 - exp(-0.04 * dtd):
					a["health"] = "D"
				elif rng.randf() < 1.0 - exp(-dtd / 3.0):
					a["health"] = "R"
					_remember(a, "se sent guéri")

	# 3. Conversations
	for a in agents:
		if a["health"] == "D" or a["place"] == "maison" or rng.randf() > 0.12:
			continue
		var others: Array = []
		for b in agents:
			if b != a and b["place"] == a["place"] and b["health"] != "D":
				others.append(b)
		if others.is_empty():
			continue
		var r: Dictionary = others[rng.randi() % others.size()]
		var text: String = LINES[rng.randi() % LINES.size()]
		if a["rumor"]:
			text = "Paraît que %s." % rumor_text
		elif a["health"] == "I":
			text = "J'ai de la fièvre, garde tes distances."
		msg_total += 1
		msgs.append({"from": a["id"], "to": r["id"], "text": text, "rumor": a["rumor"]})
		if a["rumor"] and rng.randf() < 0.3:
			r["rumor"] = true
			r["belief"] = maxi(int(r["belief"]), 1)
			_remember(r, "écoute %s : « %s »" % [a["name"], text])
	_emit(msgs)


func inject_rumor() -> void:
	var fresh: Array = []
	for a in agents:
		if not bool(a.get("rumor", false)) and str(a.get("role", "")) != "soignante":
			fresh.append(a)
	var pool: Array = fresh if fresh.size() >= 2 else agents
	var chosen: Array = []
	var msgs: Array = []
	for k in range(mini(2, pool.size())):
		var idx := rng.randi() % pool.size()
		var a: Dictionary = pool[idx]
		if a in chosen:
			continue
		chosen.append(a)
		a["rumor"] = true
		a["belief"] = maxi(int(a["belief"]), 1)
		_remember(a, "a entendu dire que %s" % rumor_text)
		msgs.append({"from": a["id"], "to": a["id"], "text": "On dit que %s !" % rumor_text, "rumor": true})
	event_seq += 1
	var t_ids: Array = []
	var t_names: Array = []
	for a in chosen:
		t_ids.append(a["id"])
		t_names.append(a["name"])
	last_event = {
		"seq": event_seq, "type": "rumor_injected",
		"day": int(t / DAY_SEC) + 1, "clock": "%02d:00" % (int(6.0 + (fmod(t, DAY_SEC) / DAY_SEC) * 24.0) % 24),
		"text": rumor_text, "targets": t_ids, "target_names": t_names,
	}
	_emit(msgs)


func official_message() -> void:
	var msgs: Array = []
	var convinced: Array = []
	for a in agents:
		_remember(a, "le dispensaire annonce : restez chez vous si vous êtes malade")
		if rng.randf() < 0.55:
			a["belief"] = mini(2, int(a["belief"]) + 1)
			a["rumor"] = false
			convinced.append(a["name"])
		if str(a.get("role", "")) == "soignante":
			msgs.append({"from": a["id"], "to": a["id"], "text": "Annonce officielle : restez chez vous si vous êtes malade !", "rumor": false})
	event_seq += 1
	last_event = {
		"seq": event_seq, "type": "official_announced",
		"day": int(t / DAY_SEC) + 1, "clock": "%02d:00" % (int(6.0 + (fmod(t, DAY_SEC) / DAY_SEC) * 24.0) % 24),
		"text": "la fièvre passe par les contacts rapprochés, restez chez vous si vous êtes malade",
		"targets": [], "target_names": convinced,
	}
	_emit(msgs)


func _routine(a: Dictionary) -> String:
	match a["role"]:
		"commerçant":
			return ["marche", "marche", "puits"][rng.randi() % 3]
		"ouvrier":
			return ["atelier", "atelier", "marche"][rng.randi() % 3]
		"parent":
			return ["ecole", "marche", "puits"][rng.randi() % 3]
		"aîné":
			return ["puits", "nord", "sud"][rng.randi() % 3]
		"soignante":
			return "dispensaire"
		_:
			return PLACES[rng.randi() % (PLACES.size() - 1)]


func _remember(a: Dictionary, text: String) -> void:
	var mem: Array = a["memory"]
	mem.push_front("J%d · %s" % [int(t / DAY_SEC) + 1, text])
	if mem.size() > 8:
		mem.pop_back()


func _emit(msgs: Array) -> void:
	var out: Array = []
	for a in agents:
		var c: Dictionary = a.duplicate(true)
		c["belief"] = BELIEFS[int(a["belief"])]
		out.append(c)
	var f := fmod(t, DAY_SEC) / DAY_SEC
	var hour := int(6.0 + f * 24.0) % 24
	state_received.emit({
		"type": "state", "day": int(t / DAY_SEC) + 1, "phase": _phase(), "clock": "%02d:00" % hour,
		"tick": tick, "messages_total": msg_total, "thinking": 0,
		"last_event": last_event if not last_event.is_empty() else null,
		"agents": out, "messages": msgs,
	})
