extends Node3D
## Observateur Fièvre grise (3D) : monde 3D en fond, panneaux d'information par-dessus.
## Source "mock" = faux moteur local, source "live" = WebSocket vers le moteur Python (v4.2 + Kafka + Gemini/Groq).

const NetClient := preload("res://net_client.gd")
const MockEngine := preload("res://mock_engine.gd")
const VillageWorld := preload("res://world3d.gd")
const CurveView := preload("res://curve_view.gd")
const SPEEDS := [1, 2, 4]

var net
var mock
var world
var curve_view
var metrics_label: RichTextLabel
var inspector: RichTextLabel
var status_label: Label
var event_banner: PanelContainer
var event_banner_label: RichTextLabel
var last_event_seq := 0
var event_banner_timer := 0.0
var source_btn: Button
var mode_btn: Button
var exec_btn: Button
var aid_btn: Button
var replay_btn: Button
var rumor_btn: Button
var official_btn: Button
var pause_btn: Button
var speed_btn: Button
var follow_btn: Button

var use_mock := false
var baseline_mode := false
var exec_mode := "async"
var merchant_aid := false
var replay_mode := false
var paused := false
var live_connected := false
var state: Dictionary = {}
var history: Array = []
var selected_id := -1
var speed_idx := 0


func _ready() -> void:
	get_viewport().msaa_3d = Viewport.MSAA_2X

	world = VillageWorld.new()
	add_child(world)
	world.agent_clicked.connect(_on_agent_clicked)

	var ui := CanvasLayer.new()
	add_child(ui)

	var root := VBoxContainer.new()
	root.set_anchors_and_offsets_preset(Control.PRESET_FULL_RECT, Control.PRESET_MODE_MINSIZE, 12)
	root.mouse_filter = Control.MOUSE_FILTER_IGNORE
	root.add_theme_constant_override("separation", 8)
	ui.add_child(root)

	var top := HBoxContainer.new()
	top.size_flags_vertical = Control.SIZE_EXPAND_FILL
	top.mouse_filter = Control.MOUSE_FILTER_IGNORE
	root.add_child(top)

	var left_col := VBoxContainer.new()
	left_col.size_flags_horizontal = Control.SIZE_EXPAND_FILL
	left_col.mouse_filter = Control.MOUSE_FILTER_IGNORE
	top.add_child(left_col)

	event_banner = PanelContainer.new()
	event_banner.visible = false
	event_banner.size_flags_horizontal = Control.SIZE_SHRINK_BEGIN
	event_banner.custom_minimum_size = Vector2(460, 0)
	event_banner.mouse_filter = Control.MOUSE_FILTER_IGNORE
	event_banner.add_theme_stylebox_override("panel", _panel_style())
	left_col.add_child(event_banner)

	event_banner_label = RichTextLabel.new()
	event_banner_label.bbcode_enabled = true
	event_banner_label.fit_content = true
	event_banner_label.scroll_active = false
	event_banner_label.mouse_filter = Control.MOUSE_FILTER_IGNORE
	event_banner.add_child(event_banner_label)

	var spacer := Control.new()
	spacer.size_flags_vertical = Control.SIZE_EXPAND_FILL
	spacer.mouse_filter = Control.MOUSE_FILTER_IGNORE
	left_col.add_child(spacer)

	var side_panel := PanelContainer.new()
	side_panel.custom_minimum_size = Vector2(390, 0)
	side_panel.add_theme_stylebox_override("panel", _panel_style())
	top.add_child(side_panel)

	var side := VBoxContainer.new()
	side.add_theme_constant_override("separation", 8)
	side_panel.add_child(side)

	var title := Label.new()
	title.text = "AGENT INSPECTÉ"
	title.add_theme_color_override("font_color", Color(1, 1, 1, 0.6))
	side.add_child(title)

	var legend := RichTextLabel.new()
	legend.bbcode_enabled = true
	legend.fit_content = true
	legend.scroll_active = false
	legend.text = "[color=#8a93b5]●[/color] sain  [color=#f2c14e]●[/color] exposé  [color=#e5484d]●[/color] infecté  [color=#46c28a]●[/color] guéri  [color=#6a6a7a]●[/color] décédé\n[color=#b57bff]◯[/color] porte la rumeur  ·  [color=#4dc9f6]■[/color] enfant (école/maison)"
	side.add_child(legend)

	metrics_label = RichTextLabel.new()
	metrics_label.bbcode_enabled = true
	metrics_label.fit_content = true
	metrics_label.scroll_active = false
	metrics_label.text = "[color=#9fd3ff]Tokens LLM :[/color] 0\n[color=#9fd3ff]Kafka :[/color] en attente"
	side.add_child(metrics_label)

	inspector = RichTextLabel.new()
	inspector.bbcode_enabled = true
	inspector.size_flags_vertical = Control.SIZE_EXPAND_FILL
	side.add_child(inspector)

	curve_view = CurveView.new()
	curve_view.custom_minimum_size = Vector2(0, 170)
	side.add_child(curve_view)

	var hint := Label.new()
	hint.text = "Clic gauche : choisir un habitant\nClic droit + glisser : tourner · Molette : zoom\nClic milieu + glisser ou ZQSD : déplacer"
	hint.add_theme_font_size_override("font_size", 11)
	hint.add_theme_color_override("font_color", Color(1, 1, 1, 0.45))
	side.add_child(hint)

	var bar_panel := PanelContainer.new()
	bar_panel.add_theme_stylebox_override("panel", _panel_style())
	root.add_child(bar_panel)

	var bar := HBoxContainer.new()
	bar.add_theme_constant_override("separation", 6)
	bar_panel.add_child(bar)

	status_label = Label.new()
	status_label.size_flags_horizontal = Control.SIZE_EXPAND_FILL
	bar.add_child(status_label)

	source_btn = _make_button("Source : live", _on_source)
	bar.add_child(source_btn)
	mode_btn = _make_button("Mode : LLM", _on_toggle_baseline)
	bar.add_child(mode_btn)
	exec_btn = _make_button("Exec : Async", _on_toggle_exec_mode)
	bar.add_child(exec_btn)
	aid_btn = _make_button("Aide comm. : non", _on_toggle_merchant_aid)
	bar.add_child(aid_btn)
	replay_btn = _make_button("Rejeu : non", _on_toggle_replay)
	bar.add_child(replay_btn)
	pause_btn = _make_button("Pause", _on_pause)
	bar.add_child(pause_btn)
	speed_btn = _make_button("Vitesse x1", _on_speed)
	bar.add_child(speed_btn)
	follow_btn = _make_button("Suivre : non", _on_follow)
	bar.add_child(follow_btn)
	rumor_btn = _make_button("Injecter rumeur", _on_inject_rumor)
	bar.add_child(rumor_btn)
	official_btn = _make_button("Message officiel", _on_official)
	bar.add_child(official_btn)
	bar.add_child(_make_button("Relancer", _on_restart))

	net = NetClient.new()
	add_child(net)
	net.state_received.connect(_on_state)
	net.connection_changed.connect(_on_connection)

	mock = MockEngine.new()
	add_child(mock)
	mock.state_received.connect(_on_state)

	_apply_source()
	_refresh_inspector()


func _process(delta: float) -> void:
	if event_banner_timer > 0.0:
		event_banner_timer -= delta / maxf(Engine.time_scale, 0.01)
		if event_banner_timer <= 0.0 and event_banner != null:
			event_banner.visible = false


func _show_event_banner(ev: Dictionary) -> void:
	if event_banner == null or event_banner_label == null:
		return
	var etype := str(ev.get("type", ""))
	var day_n := int(ev.get("day", state.get("day", 1)))
	var clk := str(ev.get("clock", state.get("clock", "")))
	var txt := _esc(str(ev.get("text", "")))
	var names: Array = ev.get("target_names", [])
	var names_str := ", ".join(PackedStringArray(names)) if names.size() > 0 else ""

	var sb := _panel_style()
	sb.set_border_width_all(2)
	var header := ""
	var sub := ""
	if etype == "rumor_injected":
		sb.border_color = Color("b57bff")
		header = "[color=#b57bff][b]RUMEUR INJECTÉE EN DIRECT[/b][/color]  [color=#a0aec0](J%d %s)[/color]" % [day_n, _esc(clk)]
		sub = "\n[color=#e2d9ff]Cibles :[/color] %s — « %s »" % [_esc(names_str), txt]
	elif etype == "official_announced":
		sb.border_color = Color("46c28a")
		header = "[color=#46c28a][b]MESSAGE OFFICIEL DU DISPENSAIRE[/b][/color]  [color=#a0aec0](J%d %s)[/color]" % [day_n, _esc(clk)]
		if baseline_mode and names.size() > 0:
			sub = "\n« %s »\n[color=#9fd3ff]Convaincus (sanitaire) :[/color] %s" % [txt, _esc(names_str)]
		else:
			sub = "\n« %s »\n[color=#9fd3ff]Diffusé à tous les habitants → réévaluation LLM en cours…[/color]" % txt
	elif etype == "merchant_aid_changed":
		sb.border_color = Color("f2c14e")
		header = "[color=#f2c14e][b]CONSEIL MUNICIPAL — AIDE COMMERÇANTS[/b][/color]  [color=#a0aec0](J%d %s)[/color]" % [day_n, _esc(clk)]
		sub = "\n« %s »" % txt
	else:
		return

	event_banner.add_theme_stylebox_override("panel", sb)
	event_banner_label.text = header + sub
	event_banner.visible = true
	event_banner_timer = 7.5


func _panel_style() -> StyleBoxFlat:
	var sb := StyleBoxFlat.new()
	sb.bg_color = Color(0.04, 0.06, 0.12, 0.82)
	sb.border_color = Color(1, 1, 1, 0.08)
	sb.set_border_width_all(1)
	sb.set_corner_radius_all(10)
	sb.set_content_margin_all(12)
	return sb


func _make_button(txt: String, cb: Callable) -> Button:
	var b := Button.new()
	b.text = txt
	b.pressed.connect(cb)
	return b


func _fmt_int(n: int) -> String:
	var neg := n < 0
	var s := str(absi(n))
	var out := ""
	var cnt := 0
	for i in range(s.length() - 1, -1, -1):
		if cnt > 0 and cnt % 3 == 0:
			out = " " + out
		out = s[i] + out
		cnt += 1
	return ("-" + out) if neg else out


func _sync_button_states() -> void:
	mode_btn.disabled = use_mock or replay_mode
	exec_btn.disabled = use_mock or replay_mode
	aid_btn.disabled = use_mock or replay_mode
	replay_btn.disabled = use_mock
	rumor_btn.disabled = replay_mode
	official_btn.disabled = replay_mode
	replay_btn.text = "Quitter rejeu" if replay_mode else "Rejeu : non"


func _apply_source() -> void:
	paused = false
	replay_mode = false
	pause_btn.text = "Pause"
	source_btn.text = "Source : mock" if use_mock else "Source : live"
	_sync_button_states()
	history.clear()
	if use_mock:
		net.stop()
		mock.start()
	else:
		mock.stop()
		net.start()
	_update_status()


func _on_source() -> void:
	use_mock = not use_mock
	_apply_source()


func _on_toggle_baseline() -> void:
	if use_mock:
		return
	baseline_mode = not baseline_mode
	mode_btn.text = "Mode : Baseline" if baseline_mode else "Mode : LLM"
	history.clear()
	net.send_json({"cmd": "set_baseline", "value": baseline_mode})


func _on_toggle_exec_mode() -> void:
	if use_mock:
		return
	exec_mode = "sync" if exec_mode == "async" else "async"
	exec_btn.text = "Exec : Sync" if exec_mode == "sync" else "Exec : Async"
	history.clear()
	net.send_json({"cmd": "set_exec_mode", "value": exec_mode})


func _on_toggle_merchant_aid() -> void:
	if use_mock or replay_mode:
		return
	merchant_aid = not merchant_aid
	aid_btn.text = "Aide comm. : OUI" if merchant_aid else "Aide comm. : non"
	net.send_json({"cmd": "merchant_aid", "value": merchant_aid})


func _on_toggle_replay() -> void:
	if use_mock:
		return
	history.clear()
	if replay_mode:
		replay_mode = false
		_sync_button_states()
		net.send_json({"cmd": "stop_replay"})
	else:
		net.send_json({"cmd": "start_replay"})


func _on_pause() -> void:
	paused = not paused
	pause_btn.text = "Reprendre" if paused else "Pause"
	if use_mock:
		mock.timer.paused = paused
	else:
		net.send_json({"cmd": "pause", "value": paused})


func _on_speed() -> void:
	speed_idx = (speed_idx + 1) % SPEEDS.size()
	Engine.time_scale = float(SPEEDS[speed_idx])
	speed_btn.text = "Vitesse x%d" % SPEEDS[speed_idx]
	if use_mock:
		mock.timer.wait_time = 1.0 / float(SPEEDS[speed_idx])
	else:
		net.send_json({"cmd": "speed", "value": SPEEDS[speed_idx]})


func _on_inject_rumor() -> void:
	if use_mock:
		mock.inject_rumor()
	else:
		net.send_json({"cmd": "inject_rumor", "text": "l'eau du puits du quartier bas est contaminée"})


func _on_official() -> void:
	if use_mock:
		mock.official_message()
	else:
		net.send_json({"cmd": "official", "text": "la fièvre passe par les contacts rapprochés, restez chez vous si vous êtes malade"})


func _on_follow() -> void:
	world.follow = not world.follow
	follow_btn.text = "Suivre : oui" if world.follow else "Suivre : non"


func _on_restart() -> void:
	history.clear()
	if use_mock:
		mock.start()
	else:
		net.send_json({"cmd": "restart"})


func _on_connection(c: bool) -> void:
	live_connected = c
	_update_status()


func _on_state(s: Dictionary) -> void:
	state = s
	if s.has("baseline"):
		baseline_mode = bool(s.get("baseline", false))
		mode_btn.text = "Mode : Baseline" if baseline_mode else "Mode : LLM"
	if s.has("exec_mode"):
		exec_mode = str(s.get("exec_mode", "async"))
		exec_btn.text = "Exec : Sync" if exec_mode == "sync" else "Exec : Async"
	if s.has("merchant_aid"):
		merchant_aid = bool(s.get("merchant_aid", false))
		aid_btn.text = "Aide comm. : OUI" if merchant_aid else "Aide comm. : non"
	var new_replay := bool(s.get("replay", false))
	if new_replay != replay_mode:
		replay_mode = new_replay
		_sync_button_states()
	if int(s.get("tick", 0)) == 0:
		history.clear()
		last_event_seq = 0
		if event_banner != null:
			event_banner.visible = false
	var ev = s.get("last_event")
	if typeof(ev) == TYPE_DICTIONARY and not (ev as Dictionary).is_empty():
		var seq := int((ev as Dictionary).get("seq", 0))
		if seq > 0 and seq != last_event_seq:
			last_event_seq = seq
			_show_event_banner(ev as Dictionary)
	var c := {"S": 0, "E": 0, "I": 0, "R": 0, "D": 0, "home": 0, "refI": -1.0}
	var ref = s.get("ref", {})
	if typeof(ref) == TYPE_DICTIONARY and ref.has("I"):
		c["refI"] = float(ref["I"])
	for a in s.get("agents", []):
		var h: String = str(a.get("health", "S"))
		c[h] = int(c.get(h, 0)) + 1
		var pl := str(a.get("place", ""))
		if pl == "maison" or (pl == "dispensaire" and str(a.get("role", "")) == "soignante"):
			c["home"] += 1
	if not bool(s.get("partial", false)):
		history.append(c)
	world.set_state(s)
	if not bool(s.get("partial", false)):
		curve_view.set_history(history)
	_update_status()
	_refresh_inspector()


func _on_agent_clicked(id: int) -> void:
	selected_id = id
	world.set_selected(id)
	_refresh_inspector()


func _update_status() -> void:
	var src := "mock" if use_mock else ("live (connecté)" if live_connected else "live (en attente)")
	var mode_txt := "BASELINE" if baseline_mode else ("LLM/%s" % exec_mode.to_upper())
	if replay_mode:
		mode_txt = "REPLAY %d/%d (0 LLM)" % [int(state.get("replay_index", 0)), int(state.get("replay_total", 0))]
	elif bool(state.get("sync_waiting", false)):
		mode_txt = "SYNC BARRIÈRE (%d/%d)" % [int(state.get("sync_done", 0)), int(state.get("sync_total", 0))]
	var tok = state.get("tokens", {})
	if typeof(tok) != TYPE_DICTIONARY:
		tok = {}
	var tok_total: int = int(tok.get("total", state.get("tokens_total", 0)))
	var tok_p: int = int(tok.get("prompt", 0))
	var tok_c: int = int(tok.get("completion", 0))

	status_label.text = "J%d · %s %s  |  %s (%d)  |  Tok : %s (↑%s ↓%s)  |  Msg : %d  |  %s" % [
		int(state.get("day", 1)), str(state.get("phase", "-")), str(state.get("clock", "")),
		mode_txt, int(state.get("thinking", 0)), _fmt_int(tok_total), _fmt_int(tok_p), _fmt_int(tok_c),
		int(state.get("messages_total", 0)), src]

	var tok_line := "[color=#9fd3ff]Tokens LLM :[/color] [b]%s[/b]" % _fmt_int(tok_total)
	var by_m = tok.get("by_model", {})
	if typeof(by_m) == TYPE_DICTIONARY and by_m.size() > 0:
		var keys: Array = by_m.keys()
		keys.sort()
		var parts: Array = []
		for m_key in keys:
			parts.append("%s : %s" % [str(m_key).capitalize(), _fmt_int(int(by_m[m_key]))])
		tok_line += "  [color=#a0aec0](%s)[/color]" % " · ".join(PackedStringArray(parts))
	var ind_err = state.get("indicators", {})
	if typeof(ind_err) == TYPE_DICTIONARY and int(ind_err.get("llm_errors", 0)) > 0:
		tok_line += "  [color=#e5484d]· %d err API[/color]" % int(ind_err.get("llm_errors", 0))

	var kf = state.get("kafka", {})
	var kf_line := ""
	if typeof(kf) == TYPE_DICTIONARY and bool(kf.get("connected", false)):
		kf_line = "[color=#46c28a]Kafka : connecté[/color]  ·  %s évts" % _fmt_int(int(kf.get("sent", 0)))
		var dlq_n := int(kf.get("dlq", 0))
		if dlq_n > 0:
			kf_line += "  ·  [color=#f2c14e]DLQ : %d[/color]" % dlq_n
		else:
			kf_line += "  ·  DLQ : 0"
		var errs := int(kf.get("errors", 0))
		if errs > 0:
			kf_line += "  [color=#e5484d](%d err)[/color]" % errs
	else:
		kf_line = "[color=#a0aec0]Kafka : inactif[/color]"

	var ind = state.get("indicators", {})
	var extra_lines := ""
	if typeof(ind) == TYPE_DICTIONARY and ind.size() > 0:
		var dom := str(ind.get("dominant_narrative", "deni"))
		var cons := int(round(float(ind.get("narrative_consensus", 0.0)) * 100.0))
		var ent := float(ind.get("narrative_entropy", 0.0))
		var n_san := int(round(float(ind.get("nord_sanitaire_rate", 0.0)) * 100.0))
		var s_san := int(round(float(ind.get("sud_sanitaire_rate", 0.0)) * 100.0))
		var open_r := int(round(float(ind.get("commercant_open_rate", 0.0)) * 100.0))
		var kids_r := int(round(float(ind.get("kids_home_rate", 0.0)) * 100.0))
		var rag_hits := int(ind.get("rag_corpus_hits", 0))
		var viol := int(ind.get("temporal_violations", 0))
		var lag_s := float(ind.get("avg_decision_sim_lag_sec", 0.0))
		var s_rounds := int(ind.get("sync_rounds", 0))
		var s_wait := float(ind.get("sync_wait_total_sec", 0.0))
		var exec_line := ""
		if replay_mode:
			exec_line = "\n[color=#4dc9f6]REJEU SQLite (0 appel LLM)[/color] · %s" % _esc(str(state.get("replay_run_id", "")))
		elif exec_mode == "sync":
			exec_line = "\n[color=#9fd3ff]Exec :[/color] [color=#f2c14e]SYNC[/color] (%d barrières · %.1fs réels)  ·  Décalage sim : %.1fs" % [s_rounds, s_wait, lag_s]
		else:
			exec_line = "\n[color=#9fd3ff]Exec :[/color] ASYNC  ·  Décalage sim moyen : %.1fs" % lag_s
		extra_lines = "\n[color=#9fd3ff]Récit :[/color] [b]%s[/b] (%d%% · H=%.2f)  ·  Sanitaire N:%d%% / S:%d%%" % [
			dom, cons, ent, n_san, s_san]
		extra_lines += "\n[color=#9fd3ff]Étals :[/color] %d%% ouverts  ·  [color=#9fd3ff]Enfants maison :[/color] %d%%  ·  [color=#9fd3ff]RAG :[/color] %d docs (C6 err: %d)" % [
			open_r, kids_r, rag_hits, viol] + exec_line

	metrics_label.text = tok_line + "\n" + kf_line + extra_lines


func _find_agent(id: int) -> Variant:
	for a in state.get("agents", []):
		if int(a.get("id", -1)) == id:
			return a
	return null


func _esc(t: String) -> String:
	return t.replace("[", "[lb]")


func _narrative_badge(narr: String) -> String:
	match narr:
		"sanitaire":
			return "[color=#46c28a]sanitaire (contacts rapprochés)[/color]"
		"rumeur":
			return "[color=#b57bff]rumeur (eau du puits)[/color]"
		_:
			return "[color=#f2c14e]déni (simple rhume)[/color]"


func _refresh_inspector() -> void:
	var a = _find_agent(selected_id)
	if a == null:
		inspector.text = "Clique sur un habitant pour voir son quartier, son foyer, son camp narratif, son raisonnement et ses souvenirs RAG."
		return
	var role := str(a.get("role", ""))
	var dist := str(a.get("district", ""))
	var dist_lbl := "Quartier Nord" if dist == "nord" else ("Quartier Sud" if dist == "sud" else "Corvale")
	var brain := str(a.get("brain", "?"))
	var t := "[b]%s[/b]  ·  %s  ·  [color=#9fd3ff]%s[/color]\n" % [_esc(str(a.get("name", "?"))), _esc(role), dist_lbl]
	var home_lbl := str(a.get("home_label", ""))
	if home_lbl == "":
		var hid := int(a.get("house", -1))
		home_lbl = "Dispensaire" if hid < 0 else ("Maison %02d" % (hid + 1))
	t += "Foyer : %s\n" % _esc(home_lbl)
	t += "Lieu : %s  ·  Santé : [b]%s[/b]\n" % [_esc(str(a.get("place", "?"))), _esc(str(a.get("health", "?")))]
	if a.has("trust_dispensary"):
		t += "Confiance dispensaire : %d%%\n" % int(round(float(a.get("trust_dispensary", 0.5)) * 100.0))
	if a.has("narrative"):
		t += "Camp narratif : %s\n" % _narrative_badge(str(a.get("narrative", "deni")))
	if role == "commerçant":
		var shop_open := bool(a.get("shop_open", false))
		var cash := float(a.get("cash_days", 0.0))
		var shop_txt := "[color=#46c28a]OUVERTE[/color]" if shop_open else "[color=#e5484d]FERMÉE[/color]"
		var cash_col := "#e5484d" if cash <= 0.8 else "#f2c14e"
		var aid_txt := "active" if merchant_aid else "aucune"
		t += "Boutique : %s  ·  Trésorerie : [color=%s]%.1f j[/color]  (aide : %s)\n" % [shop_txt, cash_col, cash, aid_txt]
	elif role == "parent":
		var kids_home := bool(a.get("keep_kids_home", false))
		t += "Enfants : %s\n" % ("[color=#f2c14e]gardés à la maison[/color]" if kids_home else "[color=#4dc9f6]scolarisés à l'école[/color]")
	elif role == "enfant":
		var pid := int(a.get("parent_id", -1))
		if pid > 0:
			t += "Parent : Agent %02d (décide école/maison)\n" % pid
	if role == "enfant":
		t += "Cerveau : [color=#4dc9f6]règles[/color] · 0 token\n"
	elif baseline_mode:
		t += "Cerveau : baseline (règles) · 0 token\n"
	else:
		t += "Cerveau : [b]%s[/b]  ·  Tokens : %s  ·  Croyance : %s\n" % [
			_esc(brain), _fmt_int(int(a.get("tokens_used", 0))), _esc(str(a.get("belief", "?")))]
	t += "Intention : %s\n" % _esc(str(a.get("intention", "")))
	var plan: Array = a.get("plan", [])
	if plan.size() > 0:
		t += "Programme : %s\n" % _esc(" > ".join(PackedStringArray(plan)))
	if bool(a.get("thinking", false)):
		t += "[color=#9fd3ff]Réfléchit en ce moment…[/color]\n"
	t += "\n"
	t += "[b]Raisonnement[/b]\n%s\n\n" % _esc(str(a.get("reasoning", "")))
	t += "[b]Mémoire[/b]\n"
	for m in a.get("memory", []):
		t += "• %s\n" % _esc(str(m))
	var rec: Array = a.get("recalled", [])
	if rec.size() > 0:
		t += "\n[b]Souvenirs & corpus rappelés (RAG)[/b]\n"
		for m in rec:
			t += "• %s\n" % _esc(str(m))
	inspector.text = t