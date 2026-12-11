extends Control
## Courbe épidémique (S, I, R, D) en regard de la part d'habitants restés chez eux.

const SERIES := {
	"S": Color("8a93b5"),
	"I": Color("e5484d"),
	"R": Color("46c28a"),
	"D": Color("707080"),
	"home": Color("b57bff"),
}
const LABELS := {"S": "sains", "I": "infectés", "R": "guéris", "D": "décès", "home": "chez eux"}
const REF_COLOR := Color(0.9, 0.28, 0.3, 0.75)

var history: Array = []


func set_history(h: Array) -> void:
	history = h
	queue_redraw()


func _draw() -> void:
	draw_rect(Rect2(Vector2.ZERO, size), Color(1, 1, 1, 0.03))
	var font := ThemeDB.fallback_font
	var top := 18.0
	var h := size.y - top - 4.0

	var lx := 6.0
	for k in SERIES:
		draw_string(font, Vector2(lx, 12.0), LABELS[k], HORIZONTAL_ALIGNMENT_LEFT, -1, 11, SERIES[k])
		lx += 62.0
	draw_string(font, Vector2(lx, 12.0), "- - SIR réf.", HORIZONTAL_ALIGNMENT_LEFT, -1, 11, REF_COLOR)

	if history.size() < 2:
		return
	var last: Dictionary = history[history.size() - 1]
	var total := 0
	for k in ["S", "E", "I", "R", "D"]:
		total += int(last.get(k, 0))
	if total <= 0:
		return
	var n := history.size()
	for k in SERIES:
		var pts := PackedVector2Array()
		for i in range(n):
			var v: float = float(history[i].get(k, 0)) / float(total)
			pts.append(Vector2(float(i) / float(n - 1) * size.x, top + h - v * h))
		draw_polyline(pts, SERIES[k], 1.5 if k != "home" else 1.2)

	# Infectés d'un SIR (SEIR) classique : même maladie, mais personne ne change de comportement.
	var dash: int = maxi(1, n / 40)
	for i in range(1, n):
		var r0: float = float(history[i - 1].get("refI", -1.0))
		var r1: float = float(history[i].get("refI", -1.0))
		if r0 < 0.0 or r1 < 0.0 or (i / dash) % 2 == 1:
			continue
		var p0 := Vector2(float(i - 1) / float(n - 1) * size.x, top + h - r0 / float(total) * h)
		var p1 := Vector2(float(i) / float(n - 1) * size.x, top + h - r1 / float(total) * h)
		draw_line(p0, p1, REF_COLOR, 1.6)
