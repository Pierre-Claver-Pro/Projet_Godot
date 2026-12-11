extends Node
## Client WebSocket vers le moteur Python (passerelle FastAPI).
## Reçoit des messages JSON {"type":"state", ...} et les republie via le signal state_received.

signal state_received(state: Dictionary)
signal runs_received(runs: Array)
signal connection_changed(connected: bool)

var url := "ws://127.0.0.1:8000/ws"
var running := false
var connected := false
var ws := WebSocketPeer.new()
var retry := 0.0


func start(u: String = "") -> void:
	if u != "":
		url = u
	running = true
	_connect()


func stop() -> void:
	running = false
	ws.close()
	_set_connected(false)


func send_json(d: Dictionary) -> void:
	if ws.get_ready_state() == WebSocketPeer.STATE_OPEN:
		ws.send_text(JSON.stringify(d))


func _connect() -> void:
	ws = WebSocketPeer.new()
	var err: int = ws.connect_to_url(url)
	if err != OK:
		retry = 2.0


func _process(delta: float) -> void:
	if not running:
		return
	if retry > 0.0:
		retry -= delta
		if retry <= 0.0:
			_connect()
		return
	ws.poll()
	var st: int = ws.get_ready_state()
	if st == WebSocketPeer.STATE_OPEN:
		_set_connected(true)
		while ws.get_available_packet_count() > 0:
			var txt: String = ws.get_packet().get_string_from_utf8()
			var parsed = JSON.parse_string(txt)
			if typeof(parsed) == TYPE_DICTIONARY:
				var mtype := str(parsed.get("type", "state"))
				if mtype == "state":
					state_received.emit(parsed)
				elif mtype == "runs_list":
					runs_received.emit(parsed.get("runs", []))
	elif st == WebSocketPeer.STATE_CLOSED:
		_set_connected(false)
		retry = 2.0


func _set_connected(v: bool) -> void:
	if v != connected:
		connected = v
		connection_changed.emit(v)
