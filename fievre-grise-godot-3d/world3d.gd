extends Node3D
## Monde 3D de Corvale (style voxel) : village, habitants animés, halo de rumeur,
## bulles de dialogue et arcs entre les agents qui se parlent.
## Aucun asset externe : tout est construit avec des boîtes et des cylindres.

signal agent_clicked(id: int)

const PLACE_POS := {
	"nord": Vector3(-28, 0, -20),
	"sud": Vector3(-28, 0, 20),
	"maison": Vector3(-13, 0, 0),
	"marche": Vector3(6, 0, 0),
	"dispensaire": Vector3(6, 0, -24),
	"ecole": Vector3(6, 0, 24),
	"puits": Vector3(32, 0, -20),
	"atelier": Vector3(32, 0, 20),
}
const PLACE_SPREAD := {"nord": 6.0, "sud": 6.0, "maison": 5.0, "marche": 8.0,
	"dispensaire": 5.0, "ecole": 6.0, "puits": 4.5, "atelier": 6.0}
const PLACE_MIN := {"marche": 0.35, "puits": 0.5}
const PLACE_LABELS := {"nord": "QUARTIER NORD", "sud": "QUARTIER SUD",
	"marche": "MARCHÉ", "dispensaire": "DISPENSAIRE", "ecole": "ÉCOLE",
	"puits": "PUITS", "atelier": "ATELIER"}

const WALK_SPEED := 6.0
const ROLE_COLORS := {
	"commerçant": Color("e8933a"),
	"ouvrier": Color("3f73d9"),
	"parent": Color("4cae66"),
	"aîné": Color("cfcfd6"),
	"soignante": Color("f4f4f8"),
	"charismatique": Color("e8c53a"),
	"enfant": Color("4dc9f6"),
}
const HEALTH_COLORS := {
	"S": Color("8a93b5"),
	"E": Color("f2c14e"),
	"I": Color("e5484d"),
	"R": Color("46c28a"),
	"D": Color("3a3a48"),
}
const RUMOR_COLOR := Color("b57bff")

var agents := {}
var cam: Camera3D
var sun: DirectionalLight3D
var cam_target := Vector3.ZERO
var cam_dist := 75.0
var cam_yaw := 0.6
var cam_pitch := 0.9
var follow := false
var selected := -1
var sel_ring: MeshInstance3D
var sel_label: Label3D
var arcs: MeshInstance3D
var arc_mesh := ImmediateMesh.new()
var active_msgs: Array = []
var event_pulses: Array = []
var last_event_seq := 0
var sun_rot := Vector3(-30, 60, 0)
var sun_energy := 1.0
var sun_color := Color(1, 0.9, 0.75)
var click_start := Vector2.ZERO
var rng := RandomNumberGenerator.new()
var solids: Array = []
# Bâtiments où l'on peut entrer : toit et murs s'effacent quand quelqu'un est dedans (comme dans Pokémon).
var buildings: Array = []
var building_by_place := {}
var home_buildings: Array = []
var nord_houses: Array = []
var sud_houses: Array = []
var home_by_id := {}
var households_sig := ""
var market_stalls: Array = []
var merchant_stall_by_id := {}
var world_env: Environment
var ambient_target := 0.9
var lights_target := 0.0
var clock := 0.0
const ROOF_FADED := 0.0
const WALL_FADED := 0.28


func _ready() -> void:
	rng.seed = 7
	_build_environment()
	_build_ground()
	_build_roads()
	_build_places()
	_build_far_world()
	_build_water()
	_build_farms()
	_build_street_life()
	_build_trees()
	_build_nature()
	_build_camera()
	_build_overlays()


# ---------------------------------------------------------------- helpers

func _mat(color: Color, emissive: bool = false) -> StandardMaterial3D:
	var m := StandardMaterial3D.new()
	m.albedo_color = color
	m.roughness = 1.0
	if emissive:
		m.emission_enabled = true
		m.emission = color
		m.emission_energy_multiplier = 1.6
	return m


func _box(parent: Node, size: Vector3, pos: Vector3, color: Color, emissive: bool = false) -> MeshInstance3D:
	var mi := MeshInstance3D.new()
	var bm := BoxMesh.new()
	bm.size = size
	mi.mesh = bm
	mi.material_override = _mat(color, emissive)
	mi.position = pos
	parent.add_child(mi)
	return mi


func _cyl(parent: Node, radius: float, height: float, pos: Vector3, color: Color, emissive: bool = false) -> MeshInstance3D:
	var mi := MeshInstance3D.new()
	var cm := CylinderMesh.new()
	cm.top_radius = radius
	cm.bottom_radius = radius
	cm.height = height
	mi.mesh = cm
	mi.material_override = _mat(color, emissive)
	mi.position = pos
	parent.add_child(mi)
	return mi


func _prism(parent: Node, size: Vector3, pos: Vector3, color: Color) -> MeshInstance3D:
	var mi := MeshInstance3D.new()
	var pm := PrismMesh.new()
	pm.size = size
	mi.mesh = pm
	mi.material_override = _mat(color)
	mi.position = pos
	parent.add_child(mi)
	return mi


func _pivot(pos: Vector3, yaw: float = 0.0) -> Node3D:
	var n := Node3D.new()
	n.position = pos
	n.rotation.y = yaw
	add_child(n)
	return n


func _label3d(text: String, pos: Vector3, size: int, px: float) -> Label3D:
	var l := Label3D.new()
	l.text = text
	l.position = pos
	l.billboard = BaseMaterial3D.BILLBOARD_ENABLED
	l.font_size = size
	l.pixel_size = px
	l.outline_size = 14
	add_child(l)
	return l


# ---------------------------------------------------------------- décor

func _build_environment() -> void:
	var env := Environment.new()
	var sky := Sky.new()
	var sm := ProceduralSkyMaterial.new()
	sm.sky_top_color = Color("4f8fd6")
	sm.sky_horizon_color = Color("bcd7ee")
	sm.ground_horizon_color = Color("bcd7ee")
	sm.ground_bottom_color = Color("6c8a5a")
	sky.sky_material = sm
	env.background_mode = Environment.BG_SKY
	env.sky = sky
	env.ambient_light_source = Environment.AMBIENT_SOURCE_SKY
	env.ambient_light_energy = 0.9
	env.tonemap_mode = Environment.TONE_MAPPER_FILMIC
	env.fog_enabled = true
	env.fog_light_color = Color("c9dff0")
	env.fog_density = 0.0012
	var we := WorldEnvironment.new()
	we.environment = env
	world_env = env
	add_child(we)

	sun = DirectionalLight3D.new()
	sun.shadow_enabled = true
	sun.directional_shadow_max_distance = 140.0
	sun.rotation_degrees = sun_rot
	sun.light_energy = sun_energy
	sun.light_color = sun_color
	add_child(sun)


func _build_ground() -> void:
	var mi := MeshInstance3D.new()
	var pm := PlaneMesh.new()
	pm.size = Vector2(150, 120)
	mi.mesh = pm
	mi.material_override = _mat(Color("5c9e4b"))
	add_child(mi)


func _road(center: Vector3, sx: float, sz: float) -> void:
	_box(self, Vector3(sx, 0.06, sz), center + Vector3(0, 0.03, 0), Color("3b3d46"))


func _build_roads() -> void:
	_road(Vector3(3, 0, 0), 66, 3.5)
	_road(Vector3(6, 0, 0), 3.5, 52)
	_road(Vector3(2, 0, -20), 60, 3.5)
	_road(Vector3(2, 0, 20), 60, 3.5)
	_road(Vector3(-28, 0, 0), 3.5, 40)


## Quatre murs fins (pas de plafond) : une fois le toit effacé, on voit l'intérieur.
func _walls(root: Node3D, w: float, d: float, h: float, color: Color) -> Array:
	var t := 0.2
	var out: Array = []
	out.append(_box(root, Vector3(w, h, t), Vector3(0, h / 2.0, d / 2.0 - t / 2.0), color))
	out.append(_box(root, Vector3(w, h, t), Vector3(0, h / 2.0, -d / 2.0 + t / 2.0), color))
	out.append(_box(root, Vector3(t, h, d - 2.0 * t), Vector3(w / 2.0 - t / 2.0, h / 2.0, 0), color))
	out.append(_box(root, Vector3(t, h, d - 2.0 * t), Vector3(-w / 2.0 + t / 2.0, h / 2.0, 0), color))
	_flat(root, Vector3(w - 0.3, 0.05, d - 0.3), Vector3(0, 0.03, 0), color.darkened(0.45))
	return out


func _register_building(root: Node3D, w: float, d: float, place: String, walls: Array, roofs: Array) -> Dictionary:
	var lamp := OmniLight3D.new()
	lamp.position = Vector3(0, 2.4, 0)
	lamp.omni_range = maxf(w, d) * 0.8
	lamp.light_color = Color(1.0, 0.78, 0.5)
	lamp.light_energy = 0.0
	root.add_child(lamp)
	var b := {"root": root, "hw": w / 2.0, "hd": d / 2.0, "place": place,
		"walls": walls, "roofs": roofs, "alpha": 1.0, "lamp": lamp}
	buildings.append(b)
	if place != "" and place != "maison":
		building_by_place[place] = b
	return b


func _house(pos: Vector3, facing: Vector3, wall: Color, roof: Color, w: float = 5.0, d: float = 4.0, h: float = 3.0, enterable: bool = false, district: String = "") -> Dictionary:
	var dir := facing - pos
	var root := _pivot(pos, atan2(dir.x, dir.z))
	solids.append([pos, maxf(w, d)])
	if not enterable:
		_box(root, Vector3(w, h, d), Vector3(0, h / 2.0, 0), wall)
		_prism(root, Vector3(w + 0.6, 1.8, d + 0.6), Vector3(0, h + 0.9, 0), roof)
		_box(root, Vector3(1.0, 1.9, 0.1), Vector3(0, 0.95, d / 2.0 + 0.02), Color("5a3a22"))
		_box(root, Vector3(0.9, 0.9, 0.1), Vector3(-w / 3.0, 1.9, d / 2.0 + 0.02), Color("a9dcff"))
		_box(root, Vector3(0.9, 0.9, 0.1), Vector3(w / 3.0, 1.9, d / 2.0 + 0.02), Color("a9dcff"))
		return {}
	var walls := _walls(root, w, d, h, wall)
	walls.append(_box(root, Vector3(1.0, 1.9, 0.1), Vector3(0, 0.95, d / 2.0 + 0.02), Color("5a3a22")))
	walls.append(_box(root, Vector3(0.9, 0.9, 0.1), Vector3(-w / 3.0, 1.9, d / 2.0 + 0.02), Color("a9dcff")))
	walls.append(_box(root, Vector3(0.9, 0.9, 0.1), Vector3(w / 3.0, 1.9, d / 2.0 + 0.02), Color("a9dcff")))
	var roofs: Array = [_prism(root, Vector3(w + 0.6, 1.8, d + 0.6), Vector3(0, h + 0.9, 0), roof)]
	# Intérieur : lit, table, tapis (contre le mur du fond, l'avant reste libre pour circuler)
	_box(root, Vector3(1.1, 0.45, 1.7), Vector3(-w / 2.0 + 0.85, 0.22, -d / 2.0 + 1.05), Color("e9e2d0"))
	_box(root, Vector3(1.1, 0.12, 0.5), Vector3(-w / 2.0 + 0.85, 0.5, -d / 2.0 + 0.45), Color("c0504d"))
	_box(root, Vector3(0.9, 0.7, 0.9), Vector3(w / 2.0 - 0.8, 0.35, -d / 2.0 + 0.8), Color("8a5a35"))
	_flat(root, Vector3(1.6, 0.02, 1.2), Vector3(0, 0.07, 0.3), Color("b5453f"))
	var b := _register_building(root, w, d, "maison", walls, roofs)
	b["district"] = district
	var lbl := Label3D.new()
	lbl.text = ""
	lbl.position = Vector3(0, h + 2.4, 0)
	lbl.billboard = BaseMaterial3D.BILLBOARD_ENABLED
	lbl.font_size = 28
	lbl.pixel_size = 0.015
	lbl.outline_size = 10
	lbl.modulate = Color(0.82, 0.92, 1.0, 0.9) if district == "nord" else Color(1.0, 0.88, 0.72, 0.9)
	root.add_child(lbl)
	b["label_node"] = lbl
	return b


func _build_places() -> void:
	var nord_walls := [Color("eef2f7"), Color("e2e8f0"), Color("f4f6fa"), Color("d8e1ec")]
	var nord_roofs := [Color("4b6b94"), Color("5a7aa6"), Color("6c5b8c"), Color("3e5c7a")]
	var sud_walls := [Color("f1e4c8"), Color("e8d3b0"), Color("f5efe0"), Color("dcc7a1")]
	var sud_roofs := [Color("c0504d"), Color("d9803a"), Color("a64b3c"), Color("b86b35")]

	# 6 maisons habitables dans le Quartier Nord (toutes accessibles, 1 maison par foyer)
	var nord_specs := [
		[Vector3(-37.0, 0, -25.5), Vector3(-37.0, 0, -20.0)],
		[Vector3(-37.0, 0, -14.5), Vector3(-37.0, 0, -20.0)],
		[Vector3(-29.0, 0, -27.5), Vector3(-29.0, 0, -20.0)],
		[Vector3(-21.0, 0, -27.5), Vector3(-21.0, 0, -20.0)],
		[Vector3(-13.0, 0, -27.5), Vector3(-13.0, 0, -20.0)],
		[Vector3(-20.0, 0, -13.0), Vector3(-20.0, 0, -20.0)],
	]
	for i in range(nord_specs.size()):
		var spec: Array = nord_specs[i]
		var hb := _house(spec[0], spec[1], nord_walls[i % 4], nord_roofs[i % 4], 4.8, 4.4, 3.0, true, "nord")
		nord_houses.append(hb)
		home_buildings.append(hb)

	# 6 maisons habitables dans le Quartier Sud / Quartier Bas (toutes accessibles, 1 maison par foyer)
	var sud_specs := [
		[Vector3(-37.0, 0, 25.5), Vector3(-37.0, 0, 20.0)],
		[Vector3(-37.0, 0, 14.5), Vector3(-37.0, 0, 20.0)],
		[Vector3(-29.0, 0, 27.5), Vector3(-29.0, 0, 20.0)],
		[Vector3(-21.0, 0, 27.5), Vector3(-21.0, 0, 20.0)],
		[Vector3(-13.0, 0, 27.5), Vector3(-13.0, 0, 20.0)],
		[Vector3(-20.0, 0, 13.0), Vector3(-20.0, 0, 20.0)],
	]
	for i in range(sud_specs.size()):
		var spec: Array = sud_specs[i]
		var hb := _house(spec[0], spec[1], sud_walls[i % 4], sud_roofs[i % 4], 4.8, 4.4, 3.0, true, "sud")
		sud_houses.append(hb)
		home_buildings.append(hb)

	_build_market(PLACE_POS["marche"])
	_build_dispensary(PLACE_POS["dispensaire"])
	_build_school(PLACE_POS["ecole"])
	_build_workshop(PLACE_POS["atelier"])
	_build_well(PLACE_POS["puits"])

	for key in PLACE_LABELS:
		var p: Vector3 = PLACE_POS[key]
		var l := _label3d(PLACE_LABELS[key], p + Vector3(0, 7.5, 0), 56, 0.025)
		l.modulate = Color(1, 1, 1, 0.9)


func _build_market(c: Vector3) -> void:
	_cyl(self, 12.0, 0.1, c + Vector3(0, 0.05, 0), Color("b8ae9c"))
	_cyl(self, 2.4, 0.7, c + Vector3(0, 0.35, 0), Color("8d8d96"))
	_cyl(self, 2.0, 0.72, c + Vector3(0, 0.36, 0), Color("2a78c9"), true)
	_cyl(self, 0.35, 2.2, c + Vector3(0, 1.1, 0), Color("8d8d96"))
	var palette := [Color("e5484d"), Color("f2c14e"), Color("46c28a"), Color("4f8fd6"), Color("b57bff"), Color("f08a4b"), Color("e86fa5")]
	for i in range(7):
		var a := TAU * float(i) / 7.0
		var dir := Vector3(-cos(a), 0, -sin(a))
		var root := _pivot(c + Vector3(cos(a), 0, sin(a)) * 10.5, atan2(dir.x, dir.z))
		_box(root, Vector3(2.6, 0.9, 1.0), Vector3(0, 0.45, 0.3), Color("8a5a35"))
		_box(root, Vector3(3.2, 0.18, 2.2), Vector3(0, 2.5, 0.2), palette[i])
		for sx in [-1.4, 1.4]:
			_box(root, Vector3(0.12, 2.5, 0.12), Vector3(sx, 1.25, 1.1), Color("5a3a22"))
			_box(root, Vector3(0.12, 2.5, 0.12), Vector3(sx, 1.25, -0.7), Color("5a3a22"))
		for k in range(4):
			_box(root, Vector3(0.3, 0.3, 0.3), Vector3(-0.9 + 0.6 * k, 1.05, 0.3), palette[(i + k + 2) % 7])
		var sign_lbl := Label3D.new()
		sign_lbl.text = ""
		sign_lbl.position = Vector3(0, 3.25, 0.2)
		sign_lbl.billboard = BaseMaterial3D.BILLBOARD_ENABLED
		sign_lbl.font_size = 28
		sign_lbl.pixel_size = 0.014
		sign_lbl.outline_size = 10
		sign_lbl.visible = false
		root.add_child(sign_lbl)
		var spot: Vector3 = root.transform * Vector3(0, 0, 1.45)
		spot.y = 0.0
		market_stalls.append({"root": root, "spot": spot, "sign": sign_lbl})


func _build_dispensary(c: Vector3) -> void:
	var root := _pivot(c + Vector3(0, 0, -7))
	var walls := _walls(root, 11, 6, 4.5, Color("f2f4f8"))
	var roofs: Array = [_box(root, Vector3(11.6, 0.4, 6.6), Vector3(0, 4.7, 0), Color("8c93a3"))]
	walls.append(_box(root, Vector3(0.6, 2.4, 0.2), Vector3(0, 3.2, 3.05), Color("e5484d"), true))
	walls.append(_box(root, Vector3(2.4, 0.6, 0.2), Vector3(0, 3.2, 3.05), Color("e5484d"), true))
	walls.append(_box(root, Vector3(1.8, 2.2, 0.1), Vector3(0, 1.1, 3.02), Color("6aa7d8")))
	walls.append(_box(root, Vector3(1.2, 1.2, 0.1), Vector3(-3.5, 2.0, 3.02), Color("a9dcff")))
	walls.append(_box(root, Vector3(1.2, 1.2, 0.1), Vector3(3.5, 2.0, 3.02), Color("a9dcff")))
	# Intérieur : lits de soins au fond, comptoir de la soignante
	for bx in [-4.0, -2.0, 2.0, 4.0]:
		_box(root, Vector3(1.2, 0.5, 2.0), Vector3(bx, 0.25, -1.7), Color("ffffff"))
		_box(root, Vector3(1.2, 0.14, 0.5), Vector3(bx, 0.57, -2.4), Color("9fd0f0"))
	_box(root, Vector3(2.4, 1.0, 0.7), Vector3(0, 0.5, -1.9), Color("c9ced6"))
	_box(root, Vector3(0.5, 0.3, 0.3), Vector3(0.6, 1.15, -1.9), Color("e5484d"))
	_register_building(root, 11, 6, "dispensaire", walls, roofs)
	solids.append([c + Vector3(0, 0, -7), 7.0])


func _build_school(c: Vector3) -> void:
	var root := _pivot(c + Vector3(0, 0, 7), PI)
	var walls := _walls(root, 13, 6, 4.2, Color("f0d27a"))
	var roofs: Array = [_prism(root, Vector3(13.6, 2.4, 6.6), Vector3(0, 5.4, 0), Color("b5453f"))]
	walls.append(_box(root, Vector3(1.8, 2.2, 0.1), Vector3(0, 1.1, 3.02), Color("5a3a22")))
	for sx in [-4.5, -2.5, 2.5, 4.5]:
		walls.append(_box(root, Vector3(1.1, 1.1, 0.1), Vector3(sx, 2.3, 3.02), Color("a9dcff")))
	_cyl(root, 0.08, 6.0, Vector3(7.5, 3.0, 3.5), Color("cfcfd6"))
	_box(root, Vector3(1.2, 0.8, 0.05), Vector3(8.1, 5.5, 3.5), Color("e5484d"))
	# Intérieur : tableau noir au fond, rangées de pupitres
	_box(root, Vector3(4.0, 1.6, 0.08), Vector3(0, 2.0, -2.85), Color("2f4a3a"))
	for row in range(2):
		for col in range(5):
			_box(root, Vector3(1.0, 0.6, 0.6), Vector3(-4.0 + 2.0 * col, 0.3, -1.6 + 1.0 * row), Color("a0703f"))
	_register_building(root, 13, 6, "ecole", walls, roofs)
	solids.append([c + Vector3(0, 0, 7), 8.0])


func _build_workshop(c: Vector3) -> void:
	var root := _pivot(c + Vector3(0, 0, 8), PI)
	var walls := _walls(root, 11, 6, 4.2, Color("a3a8b5"))
	var roofs: Array = []
	for i in range(3):
		roofs.append(_prism(root, Vector3(3.8, 1.4, 6.4), Vector3(-3.7 + 3.7 * i, 4.9, 0), Color("6b7080")))
	roofs.append(_box(root, Vector3(1.1, 5.0, 1.1), Vector3(4.2, 6.0, -1.2), Color("5a4a42")))
	walls.append(_box(root, Vector3(3.2, 2.6, 0.1), Vector3(0, 1.5, 3.02), Color("3b3d46")))
	walls.append(_box(root, Vector3(0.9, 0.9, 0.1), Vector3(-4.0, 2.4, 3.02), Color("f08a4b"), true))
	walls.append(_box(root, Vector3(0.9, 0.9, 0.1), Vector3(4.0, 2.4, 3.02), Color("f08a4b"), true))
	# Intérieur : établis, enclume, forge
	_box(root, Vector3(3.0, 0.9, 1.0), Vector3(-3.0, 0.45, -2.2), Color("8a5a35"))
	_box(root, Vector3(3.0, 0.9, 1.0), Vector3(1.0, 0.45, -2.2), Color("8a5a35"))
	_box(root, Vector3(0.7, 0.6, 0.4), Vector3(-1.2, 0.3, -0.9), Color("3b3d46"))
	_box(root, Vector3(1.2, 1.1, 1.2), Vector3(4.2, 0.55, -2.1), Color("5a4a42"))
	_box(root, Vector3(0.8, 0.3, 0.8), Vector3(4.2, 1.1, -2.1), Color("f08a4b"), true)
	_register_building(root, 11, 6, "atelier", walls, roofs)
	solids.append([c + Vector3(0, 0, 8), 7.0])


func _build_well(c: Vector3) -> void:
	_cyl(self, 1.7, 1.0, c + Vector3(0, 0.5, 0), Color("8d8d96"))
	_cyl(self, 1.3, 1.02, c + Vector3(0, 0.51, 0), Color("2a78c9"), true)
	_box(self, Vector3(0.2, 2.8, 0.2), c + Vector3(-1.5, 1.4, 0), Color("6b4a2e"))
	_box(self, Vector3(0.2, 2.8, 0.2), c + Vector3(1.5, 1.4, 0), Color("6b4a2e"))
	_prism(self, Vector3(4.2, 1.2, 2.6), c + Vector3(0, 3.4, 0), Color("b5453f"))
	solids.append([c, 3.0])


func _tree(p: Vector3) -> void:
	_box(self, Vector3(0.7, 2.4, 0.7), p + Vector3(0, 1.2, 0), Color("6b4a2e"))
	_box(self, Vector3(3.2, 2.2, 3.2), p + Vector3(0, 3.4, 0), Color("3f8f3a"))
	_box(self, Vector3(2.0, 1.6, 2.0), p + Vector3(0, 5.1, 0), Color("4fa648"))


func _blocked(p: Vector3) -> bool:
	if absf(p.z) < 3.5 or absf(p.x - 6.0) < 3.5 or absf(absf(p.z) - 20.0) < 3.5 or absf(p.x + 28.0) < 3.5:
		return true
	for key in PLACE_POS:
		if p.distance_to(PLACE_POS[key]) < 14.0:
			return true
	for s in solids:
		if p.distance_to(s[0]) < float(s[1]) + 3.0:
			return true
	return false


func _build_trees() -> void:
	var placed := 0
	var tries := 0
	while placed < 90 and tries < 1500:
		tries += 1
		var p := Vector3(rng.randf_range(-68, 68), 0, rng.randf_range(-54, 54))
		if _blocked(p):
			continue
		_tree(p)
		placed += 1


# ---------------------------------------------------------------- monde élargi

func _river_x(z: float) -> float:
	return 52.0 + sin(z * 0.12) * 3.0


func _flat(parent: Node, size: Vector3, pos: Vector3, color: Color) -> MeshInstance3D:
	var mi := _box(parent, size, pos, color)
	mi.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF
	return mi


func _cone(parent: Node, radius: float, height: float, pos: Vector3, color: Color, seg: int = 6) -> MeshInstance3D:
	var mi := MeshInstance3D.new()
	var cm := CylinderMesh.new()
	cm.top_radius = 0.0
	cm.bottom_radius = radius
	cm.height = height
	cm.radial_segments = seg
	cm.rings = 1
	mi.mesh = cm
	mi.material_override = _mat(color)
	mi.position = pos
	parent.add_child(mi)
	return mi


func _drift(node: Node3D, speed: float) -> void:
	var tw := create_tween()
	tw.tween_property(node, "position:x", 130.0, (130.0 - node.position.x) / speed)
	tw.tween_callback(_drift_loop.bind(node, speed))


func _drift_loop(node: Node3D, speed: float) -> void:
	node.position.x = -130.0
	var tw := create_tween()
	tw.tween_property(node, "position:x", 130.0, 260.0 / speed)
	tw.tween_callback(_drift_loop.bind(node, speed))


func _ripple_flow(n: MeshInstance3D, off: float, speed: float, z0: float) -> void:
	var tw := create_tween()
	tw.tween_method(_ripple_set.bind(n, off), z0, 58.0, (58.0 - z0) / speed)
	tw.tween_callback(_ripple_flow.bind(n, off, speed, -58.0))


func _ripple_set(z: float, n: MeshInstance3D, off: float) -> void:
	n.position = Vector3(_river_x(z) + off, 0.1, z)


func _build_far_world() -> void:
	# Sol étendu jusqu'à l'horizon
	var far := MeshInstance3D.new()
	var pm := PlaneMesh.new()
	pm.size = Vector2(700, 700)
	far.mesh = pm
	far.material_override = _mat(Color("6aa356"))
	far.position = Vector3(0, -0.05, 0)
	far.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF
	add_child(far)

	# Taches d'herbe plus claires ou plus sombres, hors du village
	var greens := [Color("69ad56"), Color("4f9442"), Color("77b862"), Color("5a9f49")]
	for i in range(34):
		var p := Vector3(rng.randf_range(-72, 72), 0, rng.randf_range(-57, 57))
		if absf(p.x - 3.0) < 40.0 and absf(p.z) < 36.0:
			continue
		var col: Color = greens[i % greens.size()]
		var sz := Vector3(rng.randf_range(8, 20), 0.02, rng.randf_range(8, 18))
		_flat(self, sz, Vector3(p.x, 0.006 + 0.001 * float(i), p.z), col)

	# Montagnes et collines autour du monde
	for i in range(16):
		var a := TAU * float(i) / 16.0 + rng.randf_range(-0.12, 0.12)
		var rx := 152.0 + rng.randf_range(-6, 14)
		var rz := 126.0 + rng.randf_range(-4, 12)
		var h := rng.randf_range(20, 46)
		var r := rng.randf_range(22, 34)
		var rocky := h > 30.0
		var col2 := Color("8795ab") if rocky else Color("55934a")
		var base := Vector3(cos(a) * rx, 0, sin(a) * rz)
		var m := _cone(self, r, h, base + Vector3(0, h / 2.0 - 0.5, 0), col2, 5)
		m.rotation.y = rng.randf_range(0, PI)
		m.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF
		if rocky:
			var cap := _cone(self, r * 0.31, h * 0.31, base + Vector3(0, h * 0.85 - 0.5, 0), Color("f4f7fb"), 5)
			cap.rotation.y = m.rotation.y
			cap.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF

	# Nuages qui dérivent
	for i in range(8):
		var cloud := Node3D.new()
		cloud.position = Vector3(rng.randf_range(-120, 120), rng.randf_range(125, 155), rng.randf_range(-120, 120))
		add_child(cloud)
		for k in range(4):
			_flat(cloud, Vector3(rng.randf_range(16, 30), rng.randf_range(3.0, 5.0), rng.randf_range(10, 18)),
				Vector3(rng.randf_range(-12, 12), rng.randf_range(-1, 2), rng.randf_range(-7, 7)), Color(1, 1, 1))
		_drift(cloud, rng.randf_range(1.5, 3.5))


func _build_water() -> void:
	var water := Color("3b8ed0")
	var sand := Color("d9c58c")

	# Rivière à l'est, qui serpente du nord au sud
	for z in range(-60, 66, 6):
		var zf := float(z)
		var x := _river_x(zf)
		_flat(self, Vector3(11.0, 0.04, 7.0), Vector3(x, 0.02, zf), sand)
		_flat(self, Vector3(7.4, 0.08, 7.0), Vector3(x, 0.04, zf), water)
		solids.append([Vector3(x, 0, zf), 6.0])
	for i in range(16):
		var rp := _flat(self, Vector3(0.9, 0.02, 0.25), Vector3(52, 0.1, 0), Color("b9dcf7"))
		_ripple_flow(rp, rng.randf_range(-2.5, 2.5), rng.randf_range(2.5, 4.5), rng.randf_range(-58, 58))

	# Route de l'est et pont de bois
	var bx := _river_x(0.0)
	_road(Vector3(41.0, 0, 0), 10.0, 3.5)
	_road(Vector3(66.5, 0, 0), 17.0, 3.5)
	var wood := Color("8a5a35")
	_box(self, Vector3(13.0, 0.14, 4.6), Vector3(bx, 0.1, 0), wood)
	for s in [-1, 1]:
		_box(self, Vector3(13.0, 0.14, 0.14), Vector3(bx, 0.95, float(s) * 2.2), wood)
		for k in range(6):
			_box(self, Vector3(0.22, 1.0, 0.22), Vector3(bx - 6.2 + float(k) * 2.5, 0.55, float(s) * 2.2), wood)

	# Étang au sud-ouest, avec ponton et barque
	var pc := Vector3(-56, 0, 36)
	_cyl(self, 10.4, 0.05, pc + Vector3(0, 0.025, 0), sand)
	_cyl(self, 8.6, 0.09, pc + Vector3(0, 0.045, 0), water)
	solids.append([pc, 11.0])
	for i in range(7):
		var la := rng.randf_range(0, TAU)
		var lr := rng.randf_range(1.0, 6.0)
		var pad := _cyl(self, 0.55, 0.03, pc + Vector3(cos(la) * lr, 0.1, sin(la) * lr), Color("4fa04a"))
		pad.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF
	for i in range(18):
		var ra := TAU * float(i) / 18.0 + rng.randf_range(-0.1, 0.1)
		if absf(ra - TAU) < 0.35 or ra < 0.35:
			continue
		var rh := rng.randf_range(1.0, 1.8)
		var rr := rng.randf_range(8.8, 10.0)
		_box(self, Vector3(0.14, rh, 0.14), pc + Vector3(cos(ra) * rr, rh / 2.0, sin(ra) * rr), Color("5d8f3c"))
	_box(self, Vector3(9.0, 0.12, 1.7), pc + Vector3(5.5, 0.22, 0), wood)
	for px in [1.0, 4.0, 9.5]:
		for pz in [-0.75, 0.75]:
			_box(self, Vector3(0.25, 0.8, 0.25), pc + Vector3(px, 0.3, pz), Color("6b4a2e"))
	var boat := _pivot(pc + Vector3(-1.0, 0, 5.0), 0.5)
	_box(boat, Vector3(2.8, 0.35, 1.1), Vector3(0, 0.2, 0), Color("a0522d"))
	_box(boat, Vector3(0.25, 0.1, 1.0), Vector3(0, 0.4, 0), Color("c98a5a"))


func _field(c: Vector3, w: float, d: float, crop: Color, tall: float) -> void:
	_flat(self, Vector3(w, 0.08, d), c + Vector3(0, 0.04, 0), Color("7a5535"))
	var rows := int(d / 1.8)
	for r in range(rows):
		var z := -d / 2.0 + 0.9 + float(r) * 1.8
		_box(self, Vector3(w - 1.4, tall, 0.9), c + Vector3(0, 0.08 + tall / 2.0, z), crop)
	var wood := Color("8a5a35")
	for s in [-1, 1]:
		var fz := float(s) * (d / 2.0 + 0.8)
		var fx := float(s) * (w / 2.0 + 0.9)
		_box(self, Vector3(w + 1.8, 0.12, 0.12), c + Vector3(0, 0.8, fz), wood)
		_box(self, Vector3(0.12, 0.12, d + 1.8), c + Vector3(fx, 0.8, 0), wood)
		for t in [-1, 1]:
			_box(self, Vector3(0.25, 1.2, 0.25), c + Vector3(fx, 0.6, float(t) * (d / 2.0 + 0.8)), wood)
	solids.append([c, maxf(w, d) / 2.0 + 1.0])


func _scarecrow(p: Vector3) -> void:
	var wood := Color("6b4a2e")
	_box(self, Vector3(0.16, 2.2, 0.16), p + Vector3(0, 1.1, 0), wood)
	_box(self, Vector3(1.7, 0.14, 0.14), p + Vector3(0, 1.7, 0), wood)
	_box(self, Vector3(0.9, 0.9, 0.35), p + Vector3(0, 1.5, 0), Color("c0504d"))
	_box(self, Vector3(0.5, 0.5, 0.5), p + Vector3(0, 2.4, 0), Color("e8c27a"))
	_box(self, Vector3(0.8, 0.12, 0.8), p + Vector3(0, 2.72, 0), Color("5a3a22"))
	_box(self, Vector3(0.4, 0.4, 0.4), p + Vector3(0, 2.95, 0), Color("5a3a22"))


func _hay(p: Vector3) -> void:
	_box(self, Vector3(1.6, 1.0, 1.1), p + Vector3(0, 0.5, 0), Color("d8b44c"))
	_box(self, Vector3(1.6, 1.0, 1.1), p + Vector3(1.7, 0.5, 0.2), Color("cfa940"))
	_box(self, Vector3(1.6, 1.0, 1.1), p + Vector3(0.8, 1.5, 0.1), Color("d8b44c"))
	solids.append([p + Vector3(0.8, 0, 0), 2.5])


func _barn(c: Vector3, yaw: float) -> void:
	var root := _pivot(c, yaw)
	_box(root, Vector3(9, 4.6, 7), Vector3(0, 2.3, 0), Color("b5443c"))
	var roof := _prism(root, Vector3(7.6, 3.2, 9.8), Vector3(0, 6.2, 0), Color("6b3a36"))
	roof.rotation.y = PI / 2.0
	_box(root, Vector3(3.0, 3.4, 0.12), Vector3(0, 1.7, 3.52), Color("f4ecd8"))
	_box(root, Vector3(3.0, 0.2, 0.14), Vector3(0, 1.7, 3.54), Color("b5443c"))
	_box(root, Vector3(1.2, 1.0, 0.12), Vector3(0, 4.6, 3.52), Color("f4ecd8"))
	_cyl(root, 1.6, 7.0, Vector3(6.2, 3.5, -1.0), Color("c9ced6"))
	_cyl(root, 1.7, 0.5, Vector3(6.2, 7.2, -1.0), Color("8d8d96"))
	solids.append([c, 8.0])


func _windmill(c: Vector3) -> void:
	var stone := Color("efe3c8")
	_box(self, Vector3(5.2, 3.0, 5.2), c + Vector3(0, 1.5, 0), stone)
	_box(self, Vector3(4.6, 3.0, 4.6), c + Vector3(0, 4.5, 0), stone)
	_box(self, Vector3(4.0, 3.0, 4.0), c + Vector3(0, 7.5, 0), stone)
	_prism(self, Vector3(5.0, 2.6, 5.0), c + Vector3(0, 10.3, 0), Color("b5453f"))
	_box(self, Vector3(1.2, 2.0, 0.12), c + Vector3(0, 1.0, 2.62), Color("5a3a22"))
	var hub := _pivot(c + Vector3(0, 8.2, 2.5))
	_box(hub, Vector3(0.7, 0.7, 0.7), Vector3.ZERO, Color("5a3a22"))
	for i in range(4):
		var arm := Node3D.new()
		arm.rotation.z = TAU * float(i) / 4.0
		hub.add_child(arm)
		_box(arm, Vector3(0.35, 8.0, 0.12), Vector3(0, 4.2, 0), Color("6b4a2e"))
		_box(arm, Vector3(1.6, 5.0, 0.08), Vector3(0.9, 5.0, 0.07), Color("f4ecd8"))
	var tw := create_tween().set_loops()
	tw.tween_property(hub, "rotation:z", TAU, 8.0).from(0.0)
	solids.append([c, 6.0])


func _path(center: Vector3, sx: float, sz: float) -> void:
	_flat(self, Vector3(sx, 0.07, sz), center + Vector3(0, 0.035, 0), Color("a47d55"))
	var n := int(maxf(sx, sz) / 5.0) + 1
	for i in range(n):
		var t := (float(i) + 0.5) / float(n) - 0.5
		var off := Vector3(t * sx, 0, 0) if sx > sz else Vector3(0, 0, t * sz)
		solids.append([center + off, 1.5])


func _build_farms() -> void:
	_field(Vector3(30, 0, -46), 28.0, 13.0, Color("d9b84a"), 0.9)
	_scarecrow(Vector3(30, 0.08, -46))
	_field(Vector3(-6, 0, -46), 22.0, 13.0, Color("5fae45"), 0.5)
	_field(Vector3(24, 0, 49), 30.0, 12.0, Color("8fc65a"), 0.4)
	_hay(Vector3(-23, 0, -44))
	_hay(Vector3(4, 0, 56))
	_barn(Vector3(-33, 0, -48), 0.3)
	_windmill(Vector3(-58, 0, -34))
	_path(Vector3(13.5, 0, -29.5), 2.4, 19.0)
	_path(Vector3(-44, 0, -20), 32.0, 2.4)
	_path(Vector3(-58, 0, -26), 2.4, 12.0)
	_path(Vector3(-38, 0, 20), 20.0, 2.4)
	_path(Vector3(-47, 0, 28), 2.4, 16.0)


func _lamp(p: Vector3) -> void:
	_box(self, Vector3(0.2, 3.4, 0.2), p + Vector3(0, 1.7, 0), Color("2c2f36"))
	_box(self, Vector3(0.55, 0.45, 0.55), p + Vector3(0, 3.55, 0), Color("ffd98a"), true)
	solids.append([p, 0.5])


func _build_street_life() -> void:
	for x in [-26.0, -16.0, 26.0, 33.0, 39.0, 44.0]:
		for s in [-1.0, 1.0]:
			_lamp(Vector3(x, 0, s * 2.6))
	for z in [-22.0, -16.0, 16.0, 22.0]:
		for s in [-1.0, 1.0]:
			_lamp(Vector3(6.0 + s * 2.6, 0, z))
	_box(self, Vector3(0.25, 3.0, 0.25), Vector3(70, 1.5, 3.2), Color("6b4a2e"))
	_box(self, Vector3(4.6, 1.0, 0.2), Vector3(70, 3.0, 3.2), Color("c98a5a"))
	_label3d("VERS LA CAPITALE", Vector3(70, 4.2, 3.2), 40, 0.02)


func _pine(p: Vector3) -> void:
	_box(self, Vector3(0.6, 1.8, 0.6), p + Vector3(0, 0.9, 0), Color("5a3d28"))
	_cone(self, 2.4, 2.8, p + Vector3(0, 2.9, 0), Color("2f6b3a"), 6)
	_cone(self, 1.9, 2.6, p + Vector3(0, 4.6, 0), Color("377a42"), 6)
	_cone(self, 1.3, 2.4, p + Vector3(0, 6.2, 0), Color("3f8a4a"), 6)


func _build_nature() -> void:
	# Forêts de pins aux quatre coins du monde
	var centers := [Vector3(-60, 0, -48), Vector3(-64, 0, 8), Vector3(66, 0, -36),
		Vector3(68, 0, 36), Vector3(-10, 0, 56)]
	for c in centers:
		var cc: Vector3 = c
		var placed := 0
		var tries := 0
		while placed < 14 and tries < 120:
			tries += 1
			var p := cc + Vector3(rng.randf_range(-9, 9), 0, rng.randf_range(-9, 9))
			if absf(p.x) > 72.0 or absf(p.z) > 57.0 or _blocked(p):
				continue
			_pine(p)
			placed += 1

	# Fleurs
	var petals := [Color("e5484d"), Color("f2c14e"), Color("ffffff"), Color("e86fa5"), Color("b57bff"), Color("ff9f43")]
	var made := 0
	var tries2 := 0
	while made < 150 and tries2 < 1500:
		tries2 += 1
		var p := Vector3(rng.randf_range(-72, 72), 0, rng.randf_range(-57, 57))
		if _blocked(p):
			continue
		var pc: Color = petals[rng.randi_range(0, petals.size() - 1)]
		var f := _box(self, Vector3(0.28, 0.28, 0.28), p + Vector3(0, 0.2, 0), pc)
		f.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF
		made += 1

	# Buissons
	made = 0
	tries2 = 0
	while made < 45 and tries2 < 800:
		tries2 += 1
		var p := Vector3(rng.randf_range(-72, 72), 0, rng.randf_range(-57, 57))
		if _blocked(p):
			continue
		var sz := rng.randf_range(1.0, 1.8)
		_box(self, Vector3(sz, sz * 0.7, sz), p + Vector3(0, sz * 0.35, 0), Color("3f8f3a"))
		_box(self, Vector3(sz * 0.6, sz * 0.5, sz * 0.6), p + Vector3(sz * 0.2, sz * 0.8, 0), Color("4fa648"))
		made += 1

	# Rochers
	made = 0
	tries2 = 0
	while made < 28 and tries2 < 800:
		tries2 += 1
		var p := Vector3(rng.randf_range(-72, 72), 0, rng.randf_range(-57, 57))
		if _blocked(p):
			continue
		var rs := rng.randf_range(0.8, 2.2)
		var rock := _box(self, Vector3(rs, rs * 0.6, rs * 0.8), p + Vector3(0, rs * 0.25, 0), Color("9aa0a8"))
		rock.rotation.y = rng.randf_range(0, PI)
		made += 1


func _build_camera() -> void:
	cam = Camera3D.new()
	cam.fov = 50.0
	cam.far = 500.0
	add_child(cam)
	cam.make_current()


func _build_overlays() -> void:
	sel_ring = MeshInstance3D.new()
	var tm := TorusMesh.new()
	tm.inner_radius = 0.85
	tm.outer_radius = 1.0
	sel_ring.mesh = tm
	sel_ring.material_override = _mat(Color(1, 1, 1), true)
	sel_ring.visible = false
	add_child(sel_ring)

	sel_label = _label3d("", Vector3.ZERO, 44, 0.012)
	sel_label.no_depth_test = true
	sel_label.visible = false

	arcs = MeshInstance3D.new()
	arcs.mesh = arc_mesh
	var am := StandardMaterial3D.new()
	am.shading_mode = BaseMaterial3D.SHADING_MODE_UNSHADED
	am.vertex_color_use_as_albedo = true
	am.transparency = BaseMaterial3D.TRANSPARENCY_ALPHA
	arcs.material_override = am
	arcs.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF
	add_child(arcs)


# ---------------------------------------------------------------- habitants

func _make_agent(id: int, data: Dictionary) -> Dictionary:
	var r := RandomNumberGenerator.new()
	r.seed = id * 7919
	var root := Node3D.new()
	var body := Node3D.new()
	root.add_child(body)

	var role_str := str(data.get("role", ""))
	var is_child := (role_str == "enfant")
	var role_col: Color = ROLE_COLORS.get(role_str, Color(0.7, 0.7, 0.7))
	var tones := [Color("f1c9a5"), Color("d9a679"), Color("a8744f")]
	var skin: Color = tones[id % 3]

	var legs: Array = []
	for sx in [-0.14, 0.14]:
		var lp := Node3D.new()
		lp.position = Vector3(sx, 0.75, 0)
		body.add_child(lp)
		_box(lp, Vector3(0.22, 0.75, 0.24), Vector3(0, -0.375, 0), Color("2b3350"))
		legs.append(lp)
	_box(body, Vector3(0.56, 0.72, 0.32), Vector3(0, 1.11, 0), role_col)
	var arms: Array = []
	for sx in [-0.37, 0.37]:
		var ap := Node3D.new()
		ap.position = Vector3(sx, 1.42, 0)
		body.add_child(ap)
		_box(ap, Vector3(0.16, 0.62, 0.18), Vector3(0, -0.29, 0), role_col.darkened(0.2))
		arms.append(ap)
	_box(body, Vector3(0.38, 0.38, 0.38), Vector3(0, 1.68, 0), skin)
	_box(body, Vector3(0.4, 0.12, 0.4), Vector3(0, 1.92, 0), Color("3a2a1e"))
	_box(body, Vector3(0.07, 0.07, 0.02), Vector3(-0.09, 1.7, 0.2), Color("111111"))
	_box(body, Vector3(0.07, 0.07, 0.02), Vector3(0.09, 1.7, 0.2), Color("111111"))
	if is_child:
		body.scale = Vector3(0.72, 0.72, 0.72)

	var ind := MeshInstance3D.new()
	var sm := SphereMesh.new()
	sm.radius = 0.16
	sm.height = 0.32
	ind.mesh = sm
	ind.position = Vector3(0, 1.85 if is_child else 2.35, 0)
	var ind_mat := _mat(HEALTH_COLORS["S"], true)
	ind.material_override = ind_mat
	root.add_child(ind)

	var ring := MeshInstance3D.new()
	var tm := TorusMesh.new()
	tm.inner_radius = 0.55
	tm.outer_radius = 0.72
	ring.mesh = tm
	ring.position = Vector3(0, 0.06, 0)
	ring.material_override = _mat(RUMOR_COLOR, true)
	ring.visible = false
	root.add_child(ring)

	# « … » au-dessus de la tête pendant que son LLM réfléchit
	var think := Label3D.new()
	think.text = "…"
	think.billboard = BaseMaterial3D.BILLBOARD_ENABLED
	think.font_size = 72
	think.pixel_size = 0.012
	think.outline_size = 10
	think.modulate = Color("9fd3ff")
	think.position = Vector3(0, 2.35 if is_child else 2.85, 0)
	think.visible = false
	root.add_child(think)

	add_child(root)
	return {
		"node": root, "body": body, "legs": legs, "arms": arms,
		"ind_mat": ind_mat, "ring": ring, "think": think, "data": data,
		"phase": r.randf() * TAU, "dead": false,
		"path": [], "place": "", "idle": r.randf_range(0.5, 3.0), "yaw": 0.0,
		"talk_t": 0.0, "talk_to": -1, "wave": 0.0, "speed": r.randf_range(0.85, 1.1),
		"base_speed": r.randf_range(0.85, 1.1), "bubble": null,
	}


# ---------------------------------------------------------------- lieux, portes, trajets

func _building_at(p: Vector3) -> int:
	for i in range(buildings.size()):
		var b: Dictionary = buildings[i]
		var lp: Vector3 = (b["root"] as Node3D).transform.affine_inverse() * p
		if absf(lp.x) < float(b["hw"]) and absf(lp.z) < float(b["hd"]):
			return i
	return -1


func _local_to_world(b: Dictionary, lp: Vector3) -> Vector3:
	var p: Vector3 = (b["root"] as Node3D).transform * lp
	p.y = 0.0
	return p


func _door_in(b: Dictionary) -> Vector3:
	return _local_to_world(b, Vector3(0, 0, float(b["hd"]) - 0.6))


func _door_out(b: Dictionary) -> Vector3:
	return _local_to_world(b, Vector3(0, 0, float(b["hd"]) + 1.4))


func _inside_point(b: Dictionary) -> Vector3:
	var hw: float = b["hw"]
	var hd: float = b["hd"]
	# l'avant de la pièce (les meubles sont contre le mur du fond)
	return _local_to_world(b, Vector3(rng.randf_range(-hw + 0.7, hw - 0.7), 0, rng.randf_range(-hd * 0.1, hd - 0.7)))


func _sync_households(households: Array) -> void:
	var sig := str(households.size())
	for hh in households:
		sig += "|%d:%s:%s:%d" % [
			int(hh.get("id", -1)), str(hh.get("district", "")),
			str(hh.get("owner_role", "")), (hh.get("members", []) as Array).size()]
	if sig == households_sig and not home_by_id.is_empty():
		return
	households_sig = sig
	home_by_id.clear()
	for hb in home_buildings:
		var l: Label3D = hb.get("label_node")
		if l != null:
			l.text = ""
	var ni := 0
	var si := 0
	for hh in households:
		var hid: int = int(hh.get("id", -1))
		if hid < 0:
			continue
		var dist := str(hh.get("district", "nord"))
		var hb: Dictionary
		if dist == "sud" and not sud_houses.is_empty():
			hb = sud_houses[si % sud_houses.size()]
			si += 1
		elif not nord_houses.is_empty():
			hb = nord_houses[ni % nord_houses.size()]
			ni += 1
		else:
			hb = home_buildings[hid % home_buildings.size()]
		home_by_id[hid] = hb
		var l: Label3D = hb.get("label_node")
		if l != null:
			var owner_role := str(hh.get("owner_role", "vacant"))
			var members: Array = hh.get("members", [])
			if owner_role == "vacant" or members.is_empty():
				l.text = "M%02d · libre" % (hid + 1)
			elif owner_role == "parent":
				l.text = "M%02d · Famille (%d)" % [hid + 1, members.size()]
			else:
				l.text = "M%02d · %s" % [hid + 1, owner_role.capitalize()]


func _sync_market_stalls(agents_list: Array) -> void:
	for st in market_stalls:
		(st["sign"] as Label3D).visible = false
	merchant_stall_by_id.clear()
	if market_stalls.is_empty():
		return
	var idx := 0
	for d in agents_list:
		if str(d.get("role", "")) != "commerçant":
			continue
		var aid: int = int(d.get("id", -1))
		var st: Dictionary = market_stalls[idx % market_stalls.size()]
		merchant_stall_by_id[aid] = st
		idx += 1
		var lbl: Label3D = st["sign"]
		lbl.visible = true
		var h := str(d.get("health", "S"))
		var opened := bool(d.get("shop_open", false))
		var cash := float(d.get("cash_days", 0.0))
		if h == "D":
			lbl.text = "ÉTAL A%02d · FERMÉ" % aid
			lbl.modulate = Color("8a8a99")
		elif opened:
			lbl.text = "ÉTAL A%02d · OUVERT (%.1fj)" % [aid, cash]
			lbl.modulate = Color("46c28a")
		else:
			lbl.text = "ÉTAL A%02d · FERMÉ (%.1fj)" % [aid, cash]
			lbl.modulate = Color("e5484d")


func _home_of(d: Dictionary) -> Dictionary:
	var hid: int = int(d.get("house", -1))
	if home_by_id.has(hid):
		return home_by_id[hid]
	var dist := str(d.get("district", ""))
	if dist == "sud" and not sud_houses.is_empty():
		return sud_houses[absi(hid) % sud_houses.size()]
	if dist == "nord" and not nord_houses.is_empty():
		return nord_houses[absi(hid) % nord_houses.size()]
	return home_buildings[absi(hid if hid >= 0 else int(d.get("id", 0))) % home_buildings.size()]


## Un point au hasard dans un lieu : dedans pour les bâtiments (souvent), autour du centre sinon.
func _spot_for(place: String, d: Dictionary) -> Vector3:
	if place == "maison":
		if int(d.get("house", -1)) < 0 and building_by_place.has("dispensaire"):
			return _inside_point(building_by_place["dispensaire"])
		return _inside_point(_home_of(d))
	if place == "marche" and str(d.get("role", "")) == "commerçant":
		var aid: int = int(d.get("id", -1))
		if merchant_stall_by_id.has(aid):
			var base: Vector3 = merchant_stall_by_id[aid]["spot"]
			return base + Vector3(rng.randf_range(-0.6, 0.6), 0.0, rng.randf_range(-0.6, 0.6))
	if building_by_place.has(place) and rng.randf() < 0.75:
		return _inside_point(building_by_place[place])
	var c: Vector3 = PLACE_POS.get(place, PLACE_POS["marche"])
	var spread: float = PLACE_SPREAD.get(place, 5.0)
	var min_frac: float = PLACE_MIN.get(place, 0.1)
	var a := rng.randf() * TAU
	var p := c + Vector3(cos(a), 0.0, sin(a)) * lerpf(min_frac, 1.0, sqrt(rng.randf())) * spread
	var bi := _building_at(p)
	if bi >= 0:
		p = _door_out(buildings[bi]) + Vector3(rng.randf_range(-1.5, 1.5), 0, rng.randf_range(-1.5, 1.5))
	return p


## Trajet en passant par les portes : on sort par la porte, on entre par la porte.
func _route(from: Vector3, to: Vector3) -> Array:
	var pts: Array = []
	var b1 := _building_at(from)
	var b2 := _building_at(to)
	if b1 != b2:
		if b1 >= 0:
			pts.append(_door_in(buildings[b1]))
			pts.append(_door_out(buildings[b1]))
		if b2 >= 0:
			pts.append(_door_out(buildings[b2]))
			pts.append(_door_in(buildings[b2]))
	pts.append(to)
	return pts


func _apply_health(e: Dictionary, d: Dictionary) -> void:
	var h := str(d.get("health", "S"))
	var c: Color = HEALTH_COLORS.get(h, Color.WHITE)
	var m: StandardMaterial3D = e["ind_mat"]
	m.albedo_color = c
	m.emission = c
	e["dead"] = (h == "D")
	var body: Node3D = e["body"]
	if h == "D":
		body.rotation_degrees.x = -90.0
		body.position = Vector3(0, 0.18, 0)
	else:
		body.rotation_degrees.x = 0.0
	(e["ring"] as MeshInstance3D).visible = bool(d.get("rumor", false)) and h != "D"
	var spd: float = e["base_speed"]
	if h == "I":
		spd *= 0.5
	elif h == "E":
		spd *= 0.85
	e["speed"] = spd


func set_state(s: Dictionary) -> void:
	var seen := {}
	var restart: bool = int(s.get("tick", 0)) == 0
	if restart:
		last_event_seq = 0
	var hh_list = s.get("households", [])
	if typeof(hh_list) == TYPE_ARRAY and not (hh_list as Array).is_empty():
		_sync_households(hh_list as Array)
	elif restart:
		home_by_id.clear()
		households_sig = ""
	var agents_list: Array = s.get("agents", [])
	_sync_market_stalls(agents_list)
	for d in agents_list:
		var id: int = int(d.get("id", -1))
		seen[id] = true
		var is_new := not agents.has(id)
		if is_new:
			agents[id] = _make_agent(id, d)
		var e: Dictionary = agents[id]
		e["data"] = d
		_apply_health(e, d)
		(e["think"] as Label3D).visible = bool(d.get("thinking", false)) and not bool(e["dead"])
		var place := str(d.get("place", "maison"))
		var node: Node3D = e["node"]
		if is_new or restart:
			node.position = _spot_for(place, d)
			e["place"] = place
			e["path"] = []
		elif place != str(e["place"]) and not bool(e["dead"]):
			# il change de lieu : il part tout de suite, en passant par les portes
			e["place"] = place
			e["path"] = _route(node.position, _spot_for(place, d))
			e["talk_t"] = 0.0
			e["idle"] = rng.randf_range(1.0, 3.0)
	for id in agents.keys():
		if not seen.has(id):
			(agents[id]["node"] as Node3D).queue_free()
			agents.erase(id)

	var shown := 0
	for m in s.get("messages", []):
		var fid: int = int(m.get("from", -1))
		var tid: int = int(m.get("to", -1))
		var rumor: bool = bool(m.get("rumor", false))
		active_msgs.append({"from": fid, "to": tid, "rumor": rumor, "age": 0.0})
		if shown < 6 and agents.has(fid):
			_bubble(fid, str(m.get("text", "")), rumor)
			_start_talk(fid, tid)
			shown += 1
	if active_msgs.size() > 40:
		active_msgs = active_msgs.slice(active_msgs.size() - 40)

	var ev = s.get("last_event")
	if typeof(ev) == TYPE_DICTIONARY and not (ev as Dictionary).is_empty():
		var seq := int((ev as Dictionary).get("seq", 0))
		if seq > 0 and seq != last_event_seq:
			last_event_seq = seq
			_trigger_event_visuals(ev as Dictionary)

	_set_phase(str(s.get("phase", "matin")))


func set_selected(id: int) -> void:
	selected = id


## Celui qui parle s'approche de celui qui écoute, ils se tournent l'un vers l'autre.
func _start_talk(fid: int, tid: int) -> void:
	if not agents.has(fid) or not agents.has(tid) or fid == tid:
		return
	var a: Dictionary = agents[fid]
	var b: Dictionary = agents[tid]
	if bool(a["dead"]) or bool(b["dead"]):
		return
	a["talk_to"] = tid
	b["talk_to"] = fid
	a["talk_t"] = 3.5
	b["talk_t"] = 3.5
	a["wave"] = 3.0
	b["idle"] = maxf(float(b["idle"]), 3.5)
	var ap: Vector3 = (a["node"] as Node3D).position
	var bp: Vector3 = (b["node"] as Node3D).position
	if (a["path"] as Array).is_empty() and str(a["place"]) == str(b["place"]) and ap.distance_to(bp) > 2.2:
		var dir := (ap - bp)
		dir.y = 0.0
		a["path"] = _route(ap, bp + dir.normalized() * 1.1)


func _bubble(id: int, text: String, rumor: bool) -> void:
	var e: Dictionary = agents[id]
	var old = e.get("bubble")
	if old != null and is_instance_valid(old):
		(old as Node).queue_free()
	var node: Node3D = e["node"]
	var l := Label3D.new()
	if text.length() > 46:
		l.text = text.substr(0, 44) + "…"
	else:
		l.text = text
	l.billboard = BaseMaterial3D.BILLBOARD_ENABLED
	l.no_depth_test = true
	l.font_size = 40
	l.pixel_size = 0.012
	l.outline_size = 12
	l.modulate = RUMOR_COLOR if rumor else Color(1, 1, 1)
	l.position = Vector3(0, 3.3, 0)
	node.add_child(l)
	e["bubble"] = l
	get_tree().create_timer(3.5).timeout.connect(_free_node.bind(l))


func _free_node(n: Node) -> void:
	if is_instance_valid(n):
		n.queue_free()


func _set_phase(p: String) -> void:
	match p:
		"matin":
			sun_rot = Vector3(-22, 65, 0)
			sun_energy = 0.95
			sun_color = Color(1.0, 0.82, 0.62)
			ambient_target = 0.9
			lights_target = 0.0
		"soir":
			sun_rot = Vector3(-10, 80, 0)
			sun_energy = 0.55
			sun_color = Color(1.0, 0.55, 0.35)
			ambient_target = 0.55
			lights_target = 1.2
		"nuit":
			sun_rot = Vector3(-45, 60, 0)
			sun_energy = 0.12
			sun_color = Color(0.55, 0.65, 1.0)
			ambient_target = 0.22
			lights_target = 2.0
		_:
			sun_rot = Vector3(-62, 30, 0)
			sun_energy = 1.25
			sun_color = Color(1.0, 0.97, 0.92)
			ambient_target = 0.9
			lights_target = 0.0


# ---------------------------------------------------------------- boucle

func _process(delta: float) -> void:
	var real_delta := delta / maxf(Engine.time_scale, 0.01)
	_update_camera(real_delta)
	var k := minf(1.0, delta * 1.5)
	sun.rotation_degrees = sun.rotation_degrees.lerp(sun_rot, k)
	sun.light_energy = lerpf(sun.light_energy, sun_energy, k)
	sun.light_color = sun.light_color.lerp(sun_color, k)
	world_env.ambient_light_energy = lerpf(world_env.ambient_light_energy, ambient_target, k)
	clock += delta
	for id in agents:
		_update_agent(agents[id], delta)
	_separate(delta)
	_update_buildings(delta)
	_update_selection()
	_update_arcs(delta)
	_update_event_pulses(real_delta)


## Toits et murs : effacés quand quelqu'un est à l'intérieur, réaffichés quand c'est vide.
func _update_buildings(delta: float) -> void:
	var occupied := {}
	for id in agents:
		var bi := _building_at((agents[id]["node"] as Node3D).position)
		if bi >= 0:
			occupied[bi] = true
	for i in range(buildings.size()):
		var b: Dictionary = buildings[i]
		var want := 0.0 if occupied.has(i) else 1.0
		var a: float = move_toward(float(b["alpha"]), want, delta * 3.0)
		var lamp: OmniLight3D = b["lamp"]
		lamp.light_energy = lerpf(lamp.light_energy, lights_target, minf(1.0, delta * 2.0))
		if is_equal_approx(a, float(b["alpha"])):
			continue
		b["alpha"] = a
		for m in b["roofs"]:
			_fade(m as MeshInstance3D, lerpf(ROOF_FADED, 1.0, a))
		for m in b["walls"]:
			_fade(m as MeshInstance3D, lerpf(WALL_FADED, 1.0, a))


func _fade(m: MeshInstance3D, alpha: float) -> void:
	var mat: StandardMaterial3D = m.material_override
	m.visible = alpha > 0.02
	if alpha >= 0.99:
		mat.transparency = BaseMaterial3D.TRANSPARENCY_DISABLED
		mat.albedo_color.a = 1.0
		m.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_ON
	else:
		mat.transparency = BaseMaterial3D.TRANSPARENCY_ALPHA_DEPTH_PRE_PASS
		mat.albedo_color.a = alpha
		m.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF


## Les habitants ne se marchent pas dessus.
func _separate(delta: float) -> void:
	var ids := agents.keys()
	for i in range(ids.size()):
		var ea: Dictionary = agents[ids[i]]
		if bool(ea["dead"]):
			continue
		var na: Node3D = ea["node"]
		for j in range(i + 1, ids.size()):
			var eb: Dictionary = agents[ids[j]]
			if bool(eb["dead"]):
				continue
			var nb: Node3D = eb["node"]
			var dv := na.position - nb.position
			dv.y = 0.0
			var dl := dv.length()
			if dl < 0.75 and dl > 0.001:
				var push := dv / dl * (0.75 - dl) * minf(1.0, delta * 4.0) * 0.5
				# on ne pousse jamais quelqu'un à travers un mur
				if (ea["path"] as Array).is_empty() and _building_at(na.position + push) == _building_at(na.position):
					na.position += push
				if (eb["path"] as Array).is_empty() and _building_at(nb.position - push) == _building_at(nb.position):
					nb.position -= push


## Vie ambiante : quand il n'a rien à faire, il se promène, se tourne vers un voisin, regarde autour.
func _ambient_choice(e: Dictionary) -> void:
	var d: Dictionary = e["data"]
	var node: Node3D = e["node"]
	var sick := str(d.get("health", "S")) == "I"
	e["idle"] = rng.randf_range(2.0, 5.0) * (2.0 if sick else 1.0)
	var r := rng.randf()
	if r < 0.55:
		e["path"] = _route(node.position, _spot_for(str(e["place"]), d))
		return
	if r < 0.85:
		var best := -1
		var best_d := 4.5
		for id in agents:
			var o: Dictionary = agents[id]
			if o["node"] == node or bool(o["dead"]):
				continue
			var dd := node.position.distance_to((o["node"] as Node3D).position)
			if dd < best_d:
				best_d = dd
				best = int(id)
		if best >= 0:
			e["talk_to"] = best
			e["talk_t"] = rng.randf_range(1.5, 3.0)
			return
	e["yaw"] = node.rotation.y + rng.randf_range(-1.6, 1.6)


func _update_agent(e: Dictionary, delta: float) -> void:
	var node: Node3D = e["node"]
	var body: Node3D = e["body"]
	var legs: Array = e["legs"]
	var arms: Array = e["arms"]
	var think: Label3D = e["think"]
	if think.visible:
		think.text = ".".repeat(1 + int(clock * 3.0) % 3)
	if bool(e["dead"]):
		return
	var path: Array = e["path"]
	var walking := false
	while not path.is_empty():
		var tgt: Vector3 = path[0]
		var to := tgt - node.position
		to.y = 0.0
		var dist := to.length()
		if dist < 0.15:
			path.pop_front()
			continue
		walking = true
		node.position += to / dist * minf(WALK_SPEED * float(e["speed"]) * delta, dist)
		e["yaw"] = atan2(to.x, to.z)
		break

	if walking:
		var spd: float = e["speed"]
		e["phase"] = float(e["phase"]) + delta * 11.0 * spd
		var sw: float = sin(float(e["phase"])) * 0.7
		(legs[0] as Node3D).rotation.x = sw
		(legs[1] as Node3D).rotation.x = -sw
		(arms[0] as Node3D).rotation.x = -sw
		(arms[1] as Node3D).rotation.x = sw
		body.position.y = absf(sin(float(e["phase"]))) * 0.06
		body.rotation.z = sin(float(e["phase"]) * 0.5) * 0.12 if str(e["data"].get("health", "S")) == "I" else 0.0
	else:
		var k := minf(1.0, delta * 8.0)
		for p in legs:
			(p as Node3D).rotation.x = lerpf((p as Node3D).rotation.x, 0.0, k)
		for p in arms:
			(p as Node3D).rotation.x = lerpf((p as Node3D).rotation.x, 0.0, k)
		body.rotation.z = lerpf(body.rotation.z, 0.0, k)
		body.position.y = sin(clock * 2.2 + float(e["phase"])) * 0.012   # respiration
		if float(e["talk_t"]) > 0.0:
			e["talk_t"] = float(e["talk_t"]) - delta
			var other = agents.get(int(e["talk_to"]))
			if other != null:
				var to2: Vector3 = (other["node"] as Node3D).position - node.position
				if to2.length() > 0.05:
					e["yaw"] = atan2(to2.x, to2.z)
			if float(e["wave"]) > 0.0:
				# il parle : il fait des gestes avec le bras
				(arms[1] as Node3D).rotation.x = -1.1 + sin(clock * 7.0) * 0.45
				(arms[0] as Node3D).rotation.x = -0.3 + sin(clock * 5.0 + 1.0) * 0.2
		else:
			e["idle"] = float(e["idle"]) - delta
			if float(e["idle"]) <= 0.0:
				_ambient_choice(e)
		e["wave"] = maxf(0.0, float(e["wave"]) - delta)
	node.rotation.y = lerp_angle(node.rotation.y, float(e["yaw"]), minf(1.0, delta * 8.0))


func _update_selection() -> void:
	var e = agents.get(selected)
	if e == null:
		sel_ring.visible = false
		sel_label.visible = false
		return
	var n: Node3D = e["node"]
	sel_ring.visible = true
	sel_ring.position = n.position + Vector3(0, 0.1, 0)
	sel_label.visible = true
	sel_label.position = n.position + Vector3(0, 3.7, 0)
	var d: Dictionary = e["data"]
	var dist := str(d.get("district", ""))
	var extra := ""
	if str(d.get("role", "")) == "commerçant":
		extra = " · OUVERT" if bool(d.get("shop_open", false)) else " · FERMÉ"
	elif str(d.get("role", "")) == "parent" and bool(d.get("keep_kids_home", false)):
		extra = " · enfants maison"
	var dist_txt := (" (%s)" % dist) if dist != "" else ""
	sel_label.text = "%s · %s%s%s" % [str(d.get("name", "?")), str(d.get("role", "")), dist_txt, extra]


func _update_arcs(delta: float) -> void:
	arc_mesh.clear_surfaces()
	var keep: Array = []
	var started := false
	for m in active_msgs:
		m["age"] = float(m["age"]) + delta
		if float(m["age"]) > 4.0:
			continue
		keep.append(m)
		if not agents.has(m["from"]) or not agents.has(m["to"]) or int(m["from"]) == int(m["to"]):
			continue
		var a: Vector3 = (agents[m["from"]]["node"] as Node3D).position + Vector3(0, 2.0, 0)
		var b: Vector3 = (agents[m["to"]]["node"] as Node3D).position + Vector3(0, 2.0, 0)
		var col: Color = RUMOR_COLOR if m["rumor"] else Color(1, 1, 1)
		col.a = clampf(1.0 - float(m["age"]) / 4.0, 0.0, 1.0) * 0.9
		if not started:
			arc_mesh.surface_begin(Mesh.PRIMITIVE_LINES)
			started = true
		var prev := a
		var lift: float = 2.0 + a.distance_to(b) * 0.15
		for i in range(1, 13):
			var t := float(i) / 12.0
			var p := a.lerp(b, t) + Vector3(0, sin(t * PI) * lift, 0)
			arc_mesh.surface_set_color(col)
			arc_mesh.surface_add_vertex(prev)
			arc_mesh.surface_set_color(col)
			arc_mesh.surface_add_vertex(p)
			prev = p
	if started:
		arc_mesh.surface_end()
	active_msgs = keep


func _trigger_event_visuals(ev: Dictionary) -> void:
	var etype := str(ev.get("type", ""))
	if etype == "rumor_injected":
		var targets: Array = ev.get("targets", [])
		for tid in targets:
			var aid := int(tid)
			if agents.has(aid):
				var pos: Vector3 = (agents[aid]["node"] as Node3D).position
				_spawn_event_wave(Vector3(pos.x, 0.14, pos.z), RUMOR_COLOR, 9.0, 2.4)
	elif etype == "official_announced":
		var dpos: Vector3 = PLACE_POS.get("dispensaire", Vector3(6, 0, -24))
		_spawn_event_wave(Vector3(dpos.x, 0.16, dpos.z), Color("46c28a"), 48.0, 3.2)
		_spawn_event_wave(Vector3(dpos.x, 0.18, dpos.z), Color("9fd3ff"), 28.0, 2.2)
	elif etype == "merchant_aid_changed":
		var mpos: Vector3 = PLACE_POS.get("marche", Vector3(6, 0, 0))
		_spawn_event_wave(Vector3(mpos.x, 0.16, mpos.z), Color("f2c14e"), 18.0, 2.5)


func _spawn_event_wave(pos: Vector3, col: Color, max_radius: float, duration: float = 2.6) -> void:
	var mesh_inst := MeshInstance3D.new()
	var tm := TorusMesh.new()
	tm.inner_radius = 0.86
	tm.outer_radius = 1.0
	mesh_inst.mesh = tm
	var mat := StandardMaterial3D.new()
	mat.shading_mode = BaseMaterial3D.SHADING_MODE_UNSHADED
	mat.transparency = BaseMaterial3D.TRANSPARENCY_ALPHA
	mat.albedo_color = Color(col.r, col.g, col.b, 0.9)
	mesh_inst.material_override = mat
	mesh_inst.cast_shadow = GeometryInstance3D.SHADOW_CASTING_SETTING_OFF
	mesh_inst.position = pos
	add_child(mesh_inst)
	event_pulses.append({
		"node": mesh_inst,
		"mat": mat,
		"age": 0.0,
		"dur": duration,
		"max_r": max_radius,
	})


func _update_event_pulses(delta: float) -> void:
	var keep: Array = []
	for p in event_pulses:
		p["age"] = float(p["age"]) + delta
		var dur: float = maxf(float(p["dur"]), 0.1)
		var frac: float = float(p["age"]) / dur
		var n: MeshInstance3D = p["node"]
		if frac >= 1.0 or not is_instance_valid(n):
			if is_instance_valid(n):
				n.queue_free()
			continue
		var r: float = lerpf(0.8, float(p["max_r"]), 1.0 - pow(1.0 - frac, 2.0))
		n.scale = Vector3(r, 1.0, r)
		var mat: StandardMaterial3D = p["mat"]
		mat.albedo_color.a = clampf(1.0 - frac, 0.0, 1.0) * 0.85
		keep.append(p)
	event_pulses = keep


# ---------------------------------------------------------------- caméra

func _update_camera(rd: float) -> void:
	var fwd := Vector3(-sin(cam_yaw), 0, -cos(cam_yaw))
	var right := Vector3(cos(cam_yaw), 0, -sin(cam_yaw))
	var v := Vector3.ZERO
	if Input.is_physical_key_pressed(KEY_W):
		v += fwd
	if Input.is_physical_key_pressed(KEY_S):
		v -= fwd
	if Input.is_physical_key_pressed(KEY_D):
		v += right
	if Input.is_physical_key_pressed(KEY_A):
		v -= right
	cam_target += v * cam_dist * 0.6 * rd
	if follow and agents.has(selected):
		cam_target = cam_target.lerp((agents[selected]["node"] as Node3D).position, minf(1.0, rd * 3.0))
	cam_target.x = clampf(cam_target.x, -60.0, 60.0)
	cam_target.z = clampf(cam_target.z, -50.0, 50.0)
	var off := Vector3(cos(cam_pitch) * sin(cam_yaw), sin(cam_pitch), cos(cam_pitch) * cos(cam_yaw)) * cam_dist
	cam.position = cam_target + off
	cam.look_at(cam_target, Vector3.UP)


func _unhandled_input(event: InputEvent) -> void:
	if event is InputEventMouseButton:
		var mb := event as InputEventMouseButton
		if mb.button_index == MOUSE_BUTTON_WHEEL_UP and mb.pressed:
			cam_dist = clampf(cam_dist * 0.9, 12.0, 150.0)
		elif mb.button_index == MOUSE_BUTTON_WHEEL_DOWN and mb.pressed:
			cam_dist = clampf(cam_dist * 1.1, 12.0, 150.0)
		elif mb.button_index == MOUSE_BUTTON_LEFT:
			if mb.pressed:
				click_start = mb.position
			elif mb.position.distance_to(click_start) < 6.0:
				_pick(mb.position)
	elif event is InputEventMouseMotion:
		var mm := event as InputEventMouseMotion
		if mm.button_mask & MOUSE_BUTTON_MASK_RIGHT:
			cam_yaw -= mm.relative.x * 0.005
			cam_pitch = clampf(cam_pitch + mm.relative.y * 0.005, 0.15, 1.45)
		elif mm.button_mask & MOUSE_BUTTON_MASK_MIDDLE:
			var fwd := Vector3(-sin(cam_yaw), 0, -cos(cam_yaw))
			var right := Vector3(cos(cam_yaw), 0, -sin(cam_yaw))
			var s := cam_dist * 0.0015
			cam_target += -right * mm.relative.x * s + fwd * mm.relative.y * s


func _pick(p: Vector2) -> void:
	var best := -1
	var best_d := 28.0
	for id in agents:
		var n: Node3D = agents[id]["node"]
		var head := n.position + Vector3(0, 1.2, 0)
		if cam.is_position_behind(head):
			continue
		var d := cam.unproject_position(head).distance_to(p)
		if d < best_d:
			best_d = d
			best = int(id)
	selected = best
	agent_clicked.emit(best)
