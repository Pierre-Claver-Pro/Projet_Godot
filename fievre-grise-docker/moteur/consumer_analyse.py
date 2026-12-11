"""Script d'analyse automatique des expériences Fièvre Grise (E1-E5, B1-B3, C5, F2, F5, F6).

Lit `data/corvale_history.db` (alimenté par Kafka) et génère dans `data/analyse/` :
- runs_summary.csv            : métriques complètes par run
- comparaison_configs.csv     : agrégation moyenne +/- écart-type par configuration (E2)
- sobriete_modeles.csv        : appels, tokens, latence par modèle et fournisseur (E5)
- audit_rag_f2.csv            : audit complet des documents RAG retrouvés (F2 / C6 / Q5)
- courbes_seird_comparaison.svg    : I(t) & confinement Baseline vs Multi-LLM vs SIR théorique
- emergence_recits_polarisation.svg: camps narratifs + polarisation Nord vs Sud (B1/B2)
- sobriete_tokens_latence.svg      : tokens et latence par configuration / modèle (E5)
- audit_rag_sources.svg            : sources RAG rappelées par quartier Nord vs Sud (F2)
- rapport_analyse.md               : synthèse chiffrée prête pour le rapport & la soutenance

Exécution (depuis fievre-grise-docker) :
  docker compose exec engine python consumer_analyse.py
"""
import csv
import html
import json
import math
import sqlite3
from collections import Counter, defaultdict
from pathlib import Path

from history_store import _resolve_db_path


def _mean_std(vals: list[float]) -> tuple[float, float]:
    if not vals:
        return 0.0, 0.0
    m = sum(vals) / len(vals)
    if len(vals) < 2:
        return round(m, 3), 0.0
    var = sum((x - m) ** 2 for x in vals) / (len(vals) - 1)
    return round(m, 3), round(math.sqrt(var), 3)


def _config_label(run: dict) -> str:
    rid = str(run.get("run_id", ""))
    for tag in ("all_reasoning", "llm_sync", "llm_async_aid", "llm_async", "baseline_aid", "baseline"):
        if f"_{tag}_" in rid or rid.startswith(f"{tag}_"):
            return tag
    mode = str(run.get("mode", "llm"))
    em = str(run.get("exec_mode", "async"))
    aid = "_aid" if int(run.get("merchant_aid", 0)) else ""
    if mode == "baseline":
        return f"baseline{aid}"
    return f"{mode}_{em}{aid}"


def _write_csv(path: Path, rows: list[dict], fieldnames: list[str] | None = None) -> None:
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    cols = fieldnames or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in cols})


# ───────────── GÉNÉRATEUR SVG LÉGER (0 DÉPENDANCE, VECTORIEL NET) ─────────────

PALETTE = ["#e5484d", "#3f73d9", "#46c28a", "#e8933a", "#b57bff", "#4dc9f6", "#f2c14e"]


def _svg_line_chart(
    out_path: Path,
    title: str,
    subtitle: str,
    x_label: str,
    y_label: str,
    series: list[dict],
    width: int = 860,
    height: int = 430,
) -> None:
    ml, mr, mt, mb = 68, 30, 62, 74
    pw, ph = width - ml - mr, height - mt - mb

    all_x = [pt[0] for s in series for pt in s["points"]] or [0, 1]
    all_y = [pt[1] for s in series for pt in s["points"]] or [0, 1]
    xmin, xmax = min(all_x), max(all_x)
    ymin, ymax = 0.0, max(all_y) * 1.12 or 1.0
    if xmax <= xmin:
        xmax = xmin + 1

    def sx(x):
        return ml + (x - xmin) / (xmax - xmin) * pw

    def sy(y):
        return mt + ph - (y - ymin) / (ymax - ymin) * ph

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#0f1524" rx="10"/>',
        f'<text x="{ml}" y="28" fill="#f1f5f9" font-family="Segoe UI, Arial" font-size="17" font-weight="bold">{html.escape(title)}</text>',
        f'<text x="{ml}" y="47" fill="#94a3b8" font-family="Segoe UI, Arial" font-size="12">{html.escape(subtitle)}</text>',
    ]

    # Grille horizontale
    for i in range(5):
        yv = ymin + (ymax - ymin) * i / 4.0
        yp = sy(yv)
        parts.append(f'<line x1="{ml}" y1="{yp:.1f}" x2="{ml + pw}" y2="{yp:.1f}" stroke="#23304a" stroke-width="1"/>')
        parts.append(f'<text x="{ml - 8}" y="{yp + 4:.1f}" text-anchor="end" fill="#94a3b8" font-family="Segoe UI, Arial" font-size="11">{yv:.1f}</text>')

    # Grille verticale
    for i in range(6):
        xv = xmin + (xmax - xmin) * i / 5.0
        xp = sx(xv)
        parts.append(f'<line x1="{xp:.1f}" y1="{mt}" x2="{xp:.1f}" y2="{mt + ph}" stroke="#1c273d" stroke-width="1"/>')
        parts.append(f'<text x="{xp:.1f}" y="{mt + ph + 18}" text-anchor="middle" fill="#94a3b8" font-family="Segoe UI, Arial" font-size="11">{int(round(xv))}</text>')

    # Axes
    parts.append(f'<line x1="{ml}" y1="{mt}" x2="{ml}" y2="{mt + ph}" stroke="#475569" stroke-width="1.5"/>')
    parts.append(f'<line x1="{ml}" y1="{mt + ph}" x2="{ml + pw}" y2="{mt + ph}" stroke="#475569" stroke-width="1.5"/>')
    parts.append(f'<text x="{ml + pw / 2:.1f}" y="{height - 34}" text-anchor="middle" fill="#cbd5e1" font-family="Segoe UI, Arial" font-size="12">{html.escape(x_label)}</text>')
    parts.append(
        f'<text x="18" y="{mt + ph / 2:.1f}" text-anchor="middle" fill="#cbd5e1" font-family="Segoe UI, Arial" font-size="12" '
        f'transform="rotate(-90 18 {mt + ph / 2:.1f})">{html.escape(y_label)}</text>'
    )

    # Courbes
    for idx, s in enumerate(series):
        pts = s["points"]
        if len(pts) < 2:
            continue
        col = s.get("color", PALETTE[idx % len(PALETTE)])
        dash = ' stroke-dasharray="6,4"' if s.get("dashed") else ""
        d_str = " ".join(f"{'M' if k == 0 else 'L'}{sx(x):.1f},{sy(y):.1f}" for k, (x, y) in enumerate(pts))
        parts.append(f'<path d="{d_str}" fill="none" stroke="{col}" stroke-width="2.4"{dash}/>')

    # Légende en bas
    lx = ml
    ly = height - 12
    for idx, s in enumerate(series):
        col = s.get("color", PALETTE[idx % len(PALETTE)])
        dash = ' stroke-dasharray="5,3"' if s.get("dashed") else ""
        parts.append(f'<line x1="{lx}" y1="{ly - 4}" x2="{lx + 18}" y2="{ly - 4}" stroke="{col}" stroke-width="3"{dash}/>')
        lbl = html.escape(s["label"])
        parts.append(f'<text x="{lx + 24}" y="{ly}" fill="#e2e8f0" font-family="Segoe UI, Arial" font-size="11">{lbl}</text>')
        lx += max(125, len(s["label"]) * 7 + 36)

    parts.append("</svg>")
    out_path.write_text("\n".join(parts), encoding="utf-8")


def _svg_bar_chart(
    out_path: Path,
    title: str,
    subtitle: str,
    y_label: str,
    bars: list[tuple[str, float, str]],
    width: int = 860,
    height: int = 400,
) -> None:
    ml, mr, mt, mb = 74, 30, 62, 82
    pw, ph = width - ml - mr, height - mt - mb
    ymax = max((v for _, v, _ in bars), default=1.0) * 1.18 or 1.0

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#0f1524" rx="10"/>',
        f'<text x="{ml}" y="28" fill="#f1f5f9" font-family="Segoe UI, Arial" font-size="17" font-weight="bold">{html.escape(title)}</text>',
        f'<text x="{ml}" y="47" fill="#94a3b8" font-family="Segoe UI, Arial" font-size="12">{html.escape(subtitle)}</text>',
    ]
    for i in range(5):
        yv = ymax * i / 4.0
        yp = mt + ph - (yv / ymax) * ph
        parts.append(f'<line x1="{ml}" y1="{yp:.1f}" x2="{ml + pw}" y2="{yp:.1f}" stroke="#23304a" stroke-width="1"/>')
        parts.append(f'<text x="{ml - 8}" y="{yp + 4:.1f}" text-anchor="end" fill="#94a3b8" font-family="Segoe UI, Arial" font-size="11">{yv:.0f}</text>')

    parts.append(f'<line x1="{ml}" y1="{mt}" x2="{ml}" y2="{mt + ph}" stroke="#475569" stroke-width="1.5"/>')
    parts.append(f'<line x1="{ml}" y1="{mt + ph}" x2="{ml + pw}" y2="{mt + ph}" stroke="#475569" stroke-width="1.5"/>')
    parts.append(
        f'<text x="18" y="{mt + ph / 2:.1f}" text-anchor="middle" fill="#cbd5e1" font-family="Segoe UI, Arial" font-size="12" '
        f'transform="rotate(-90 18 {mt + ph / 2:.1f})">{html.escape(y_label)}</text>'
    )

    n = max(1, len(bars))
    slot = pw / n
    bw = min(68.0, slot * 0.58)
    for i, (lbl, val, col) in enumerate(bars):
        cx = ml + (i + 0.5) * slot
        bh = (val / ymax) * ph
        y = mt + ph - bh
        parts.append(f'<rect x="{cx - bw / 2:.1f}" y="{y:.1f}" width="{bw:.1f}" height="{max(1.0, bh):.1f}" fill="{col}" rx="4"/>')
        val_txt = f"{val:.1f}" if (0 < val < 10) else f"{val:.0f}"
        parts.append(f'<text x="{cx:.1f}" y="{y - 6:.1f}" text-anchor="middle" fill="#f8fafc" font-family="Segoe UI, Arial" font-size="11" font-weight="bold">{val_txt}</text>')
        parts.append(f'<text x="{cx:.1f}" y="{mt + ph + 18}" text-anchor="middle" fill="#cbd5e1" font-family="Segoe UI, Arial" font-size="11">{html.escape(lbl)}</text>')

    parts.append("</svg>")
    out_path.write_text("\n".join(parts), encoding="utf-8")


# ───────────── ANALYSE PRINCIPALE ─────────────

def run_analysis() -> Path:
    db_path = _resolve_db_path()
    out_dir = db_path.parent / "analyse"
    out_dir.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row

    # 1. Résumé par run (F5)
    runs_raw = conn.execute(
        """
        SELECT
            r.*,
            ROUND(AVG(tm.confinement_rate), 3) AS avg_confinement_rate,
            ROUND(AVG(tm.rumor_rate), 3) AS avg_rumor_rate,
            ROUND(AVG(tm.commercant_open_rate), 3) AS avg_merchant_open_rate,
            ROUND(AVG(tm.kids_home_rate), 3) AS avg_kids_home_rate,
            ROUND(AVG(tm.narrative_consensus), 3) AS avg_narrative_consensus,
            ROUND(AVG(tm.narrative_entropy), 3) AS avg_narrative_entropy,
            ROUND(AVG(tm.nord_sanitaire_rate), 3) AS avg_nord_sanitaire,
            ROUND(AVG(tm.sud_sanitaire_rate), 3) AS avg_sud_sanitaire,
            ROUND(AVG(tm.avg_decision_sim_lag_sec), 2) AS avg_sim_lag_sec,
            (SELECT ROUND(AVG(d.latency_sec), 2) FROM llm_decisions d WHERE d.run_id = r.run_id) AS avg_llm_latency_sec,
            (SELECT COUNT(*) FROM snapshots s WHERE s.run_id = r.run_id) AS snapshots_count
        FROM runs r
        LEFT JOIN tick_metrics tm ON tm.run_id = r.run_id
        GROUP BY r.run_id
        ORDER BY r.started_at DESC, r.run_id DESC
        """
    ).fetchall()

    runs_rows = []
    for r in runs_raw:
        d = dict(r)
        d["config"] = _config_label(d)
        runs_rows.append(d)

    _write_csv(
        out_dir / "runs_summary.csv",
        runs_rows,
        [
            "config", "run_id", "mode", "exec_mode", "seed", "merchant_aid",
            "last_tick", "last_day", "total_events", "total_tokens", "llm_calls", "llm_errors", "dlq_events",
            "peak_infected", "final_dead", "dominant_narrative",
            "avg_confinement_rate", "avg_merchant_open_rate", "avg_kids_home_rate",
            "avg_narrative_consensus", "avg_narrative_entropy", "avg_nord_sanitaire", "avg_sud_sanitaire",
            "avg_sim_lag_sec", "avg_llm_latency_sec", "snapshots_count",
        ],
    )

    # 2. Comparaison par configuration (moyenne +/- écart-type, E2)
    by_cfg: dict[str, list[dict]] = defaultdict(list)
    for d in runs_rows:
        if int(d.get("last_tick") or 0) >= 10:
            by_cfg[d["config"]].append(d)

    cfg_rows = []
    for cfg in sorted(by_cfg.keys()):
        grp = by_cfg[cfg]
        pk_m, pk_s = _mean_std([float(x.get("peak_infected") or 0) for x in grp])
        dead_m, dead_s = _mean_std([float(x.get("final_dead") or 0) for x in grp])
        conf_m, conf_s = _mean_std([float(x.get("avg_confinement_rate") or 0) * 100 for x in grp])
        shop_m, shop_s = _mean_std([float(x.get("avg_merchant_open_rate") or 0) * 100 for x in grp])
        cons_m, _ = _mean_std([float(x.get("avg_narrative_consensus") or 0) * 100 for x in grp])
        nord_m, _ = _mean_std([float(x.get("avg_nord_sanitaire") or 0) * 100 for x in grp])
        sud_m, _ = _mean_std([float(x.get("avg_sud_sanitaire") or 0) * 100 for x in grp])
        tok_m, tok_s = _mean_std([float(x.get("total_tokens") or 0) for x in grp])
        lag_m, _ = _mean_std([float(x.get("avg_sim_lag_sec") or 0) for x in grp])
        lat_m, _ = _mean_std([float(x.get("avg_llm_latency_sec") or 0) for x in grp])
        cfg_rows.append({
            "config": cfg,
            "n_runs": len(grp),
            "peak_infected_mean": pk_m,
            "peak_infected_std": pk_s,
            "final_dead_mean": dead_m,
            "final_dead_std": dead_s,
            "confinement_pct_mean": conf_m,
            "confinement_pct_std": conf_s,
            "merchant_open_pct_mean": shop_m,
            "merchant_open_pct_std": shop_s,
            "narrative_consensus_pct": cons_m,
            "nord_sanitaire_pct": nord_m,
            "sud_sanitaire_pct": sud_m,
            "tokens_mean": tok_m,
            "tokens_std": tok_s,
            "avg_sim_lag_sec": lag_m,
            "avg_llm_latency_sec": lat_m,
        })
    _write_csv(out_dir / "comparaison_configs.csv", cfg_rows)

    # 3. Sobriété par modèle & fournisseur (E5)
    model_rows = [
        dict(r)
        for r in conn.execute(
            """
            SELECT
                brain, provider, model,
                COUNT(*) AS calls,
                SUM(prompt_tokens) AS prompt_tokens,
                SUM(completion_tokens) AS completion_tokens,
                SUM(total_tokens) AS total_tokens,
                ROUND(AVG(total_tokens), 1) AS avg_tokens_per_call,
                ROUND(AVG(latency_sec), 2) AS avg_latency_sec,
                ROUND(AVG(sim_lag_sec), 2) AS avg_sim_lag_sec
            FROM llm_decisions
            GROUP BY brain, provider, model
            ORDER BY total_tokens DESC
            """
        ).fetchall()
    ]
    _write_csv(out_dir / "sobriete_modeles.csv", model_rows)

    # 4. Audit RAG (F2 + C6 + Q5 jury)
    rag_rows = [
        dict(r)
        for r in conn.execute(
            """
            SELECT
                doc_id, layer, source_type,
                COUNT(*) AS retrievals,
                SUM(CASE WHEN district = 'nord' THEN 1 ELSE 0 END) AS nord_hits,
                SUM(CASE WHEN district = 'sud' THEN 1 ELSE 0 END) AS sud_hits,
                ROUND(AVG(score), 3) AS avg_score,
                SUM(CASE WHEN published_day > day THEN 1 ELSE 0 END) AS temporal_violations_c6
            FROM rag_retrievals
            GROUP BY doc_id, layer, source_type
            ORDER BY retrievals DESC
            """
        ).fetchall()
    ]
    _write_csv(out_dir / "audit_rag_f2.csv", rag_rows)

    # Exemples concrets de récupération RAG pertinente vs trompeuse (F2 / Q5)
    rag_good_example = conn.execute(
        """
        SELECT run_id, tick, day, name, role, district, brain, model, narrative, reasoning, rag_hits_json
        FROM llm_decisions
        WHERE narrative = 'sanitaire' AND rag_hits_json LIKE '%COR-DISP%'
        ORDER BY id DESC LIMIT 1
        """
    ).fetchone()
    rag_misleading_example = conn.execute(
        """
        SELECT run_id, tick, day, name, role, district, brain, model, narrative, reasoning, rag_hits_json
        FROM llm_decisions
        WHERE narrative = 'rumeur' AND (rag_hits_json LIKE '%COR-ARCH-01%' OR rag_hits_json LIKE '%COR-RUM-%')
        ORDER BY id DESC LIMIT 1
        """
    ).fetchone()

    # 5. Graphique 1 : Courbes SEIRD I(t) par config + SIR théorique de référence (B3/E1/C5)
    seird_series = []
    ref_added = False
    for idx, cfg in enumerate(sorted(by_cfg.keys())):
        # Prend le run le plus long de cette config qui possède des tick_metrics
        cand_ids = [x["run_id"] for x in by_cfg[cfg]]
        best_rid = None
        best_pts = []
        best_ref = []
        for rid in cand_ids:
            trows = conn.execute(
                "SELECT tick, i_count, ref_i FROM tick_metrics WHERE run_id = ? ORDER BY tick ASC",
                (rid,),
            ).fetchall()
            if len(trows) > len(best_pts):
                best_rid = rid
                best_pts = [(int(r["tick"]), float(r["i_count"])) for r in trows]
                best_ref = [(int(r["tick"]), float(r["ref_i"])) for r in trows]
        if best_pts:
            seird_series.append({
                "label": cfg,
                "points": best_pts,
                "color": PALETTE[idx % len(PALETTE)],
            })
            if not ref_added and best_ref:
                seird_series.append({
                    "label": "SIR théorique (réf)",
                    "points": best_ref,
                    "color": "#94a3b8",
                    "dashed": True,
                })
                ref_added = True

    _svg_line_chart(
        out_dir / "courbes_seird_comparaison.svg",
        "Comparaison épidémiologique I(t) — Baseline vs Multi-LLM vs SIR théorique",
        "Nombre d'habitants infectés actifs au fil des ticks simulés (exigences B3 / E1 / C5)",
        "Ticks simulés (180 ticks = 1 jour)",
        "Infectés actifs I(t)",
        seird_series,
    )

    # 6. Graphique 2 : Émergence & polarisation Nord vs Sud (sur le meilleur run LLM)
    llm_best = conn.execute(
        """
        SELECT r.run_id, COUNT(tm.tick) AS n_pts
        FROM runs r JOIN tick_metrics tm ON tm.run_id = r.run_id
        WHERE r.mode = 'llm'
        GROUP BY r.run_id
        ORDER BY r.total_tokens DESC, n_pts DESC
        LIMIT 1
        """
    ).fetchone()
    pol_series = []
    pol_sub = "Aucun run LLM avec métriques"
    if llm_best:
        rid_p = llm_best["run_id"]
        pol_sub = f"Run : {rid_p} — consensus narratif, entropie et adhésion sanitaire Nord vs Sud (B1/B2)"
        prows = conn.execute(
            """
            SELECT tick, narrative_consensus, narrative_entropy, nord_sanitaire_rate, sud_sanitaire_rate, commercant_open_rate
            FROM tick_metrics WHERE run_id = ? ORDER BY tick ASC
            """,
            (rid_p,),
        ).fetchall()
        pol_series = [
            {"label": "Consensus récit (%)", "points": [(int(r["tick"]), float(r["narrative_consensus"]) * 100) for r in prows], "color": "#4dc9f6"},
            {"label": "Sanitaire Nord (%)", "points": [(int(r["tick"]), float(r["nord_sanitaire_rate"]) * 100) for r in prows], "color": "#46c28a"},
            {"label": "Sanitaire Sud (%)", "points": [(int(r["tick"]), float(r["sud_sanitaire_rate"]) * 100) for r in prows], "color": "#b57bff"},
            {"label": "Étals ouverts (%)", "points": [(int(r["tick"]), float(r["commercant_open_rate"]) * 100) for r in prows], "color": "#e8933a"},
        ]
    _svg_line_chart(
        out_dir / "emergence_recits_polarisation.svg",
        "Émergence du récit partagé, polarisation Nord/Sud et ouverture des étals",
        pol_sub,
        "Ticks simulés",
        "Pourcentage (%)",
        pol_series,
    )

    # 7. Graphique 3 : Sobriété (Tokens moyens par configuration — E5)
    tok_bars = [
        (r["config"], float(r["tokens_mean"]), PALETTE[i % len(PALETTE)])
        for i, r in enumerate(cfg_rows)
    ]
    _svg_bar_chart(
        out_dir / "sobriete_tokens_latence.svg",
        "Bilan de sobriété — Tokens moyens consommés par configuration (E5)",
        "Comparaison Baseline (0 tok) vs Multi-modèles hybride vs Tout-grand-modèle",
        "Tokens moyens / run",
        tok_bars,
    )

    # 8. Graphique 4 : Audit RAG par type de source (F2)
    src_counts = conn.execute(
        """
        SELECT source_type, COUNT(*) AS cnt
        FROM rag_retrievals
        WHERE layer = 'corpus'
        GROUP BY source_type
        ORDER BY cnt DESC
        """
    ).fetchall()
    rag_bars = [
        (str(r["source_type"]).replace("_", " "), float(r["cnt"]), PALETTE[i % len(PALETTE)])
        for i, r in enumerate(src_counts)
    ]
    _svg_bar_chart(
        out_dir / "audit_rag_sources.svg",
        "Audit RAG (F2) — Documents du corpus Corvale rappelés par source",
        "Répartition des 5 sources documentaires filtrées par horloge simulée (C6)",
        "Nombre de récupérations",
        rag_bars,
    )

    # 9. Rapport Markdown synthétique prêt pour le rendu
    total_c6_viol = sum(int(r.get("temporal_violations_c6") or 0) for r in rag_rows)
    total_events = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    total_dlq = conn.execute("SELECT COUNT(*) FROM events WHERE topic LIKE '%.dlq'").fetchone()[0]

    md = [
        "# Rapport d'analyse expérimentale — Fièvre Grise (Corvale)",
        "",
        f"- **Base analytique SQLite** : `{db_path.name}` ({total_events} événements Kafka ingérés, {len(runs_rows)} runs, {total_dlq} événements isolés en DLQ `fievre.dlq`).",
        f"- **Garde-fou temporel RAG (C6)** : `{total_c6_viol}` violation(s) temporelle(s) détectée(s) sur l'ensemble des récupérations.",
        "",
        "## 1. Comparaison multi-configurations (moyenne ± écart-type, E1 / E2 / C5)",
        "",
        "| Config | Runs | Pic infectés | Décès finaux | Confinement (%) | Étals ouverts (%) | Sanitaire Nord / Sud (%) | Tokens moyens | Lag sim (s) | Latence LLM (s) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in cfg_rows:
        md.append(
            f"| `{r['config']}` | {r['n_runs']} | {r['peak_infected_mean']:.2f} ± {r['peak_infected_std']:.2f} "
            f"| {r['final_dead_mean']:.2f} ± {r['final_dead_std']:.2f} "
            f"| {r['confinement_pct_mean']:.1f} ± {r['confinement_pct_std']:.1f} "
            f"| {r['merchant_open_pct_mean']:.1f} ± {r['merchant_open_pct_std']:.1f} "
            f"| {r['nord_sanitaire_pct']:.0f}% / {r['sud_sanitaire_pct']:.0f}% "
            f"| {r['tokens_mean']:.0f} ± {r['tokens_std']:.0f} "
            f"| {r['avg_sim_lag_sec']:.2f} | {r['avg_llm_latency_sec']:.2f} |"
        )

    md += [
        "",
        "## 2. Sobriété par modèle et fournisseur (E5)",
        "",
        "| Cerveau | Fournisseur | Modèle | Appels | Prompt tok | Complétion tok | Total tok | Moy tok/appel | Latence moy (s) |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for m in model_rows:
        md.append(
            f"| `{m['brain']}` | {m['provider']} | `{m['model']}` | {m['calls']} | {m['prompt_tokens']} "
            f"| {m['completion_tokens']} | {m['total_tokens']} | {m['avg_tokens_per_call']} | {m['avg_latency_sec']} |"
        )

    md += [
        "",
        "## 3. Audit de récupération RAG (F2 & Question 5 du jury)",
        "",
        "| Doc ID | Couche | Type de source | Récupérations | Nord | Sud | Score BM25 moy | Violations C6 |",
        "|---|---|---|---:|---:|---:|---:|---:|",
    ]
    for rr in rag_rows[:15]:
        md.append(
            f"| `{rr['doc_id']}` | {rr['layer']} | {rr['source_type']} | {rr['retrievals']} "
            f"| {rr['nord_hits']} | {rr['sud_hits']} | {rr['avg_score']} | {rr['temporal_violations_c6']} |"
        )

    md += ["", "### Exemples tracés (récupération pertinente vs trompeuse)"]
    if rag_good_example:
        g = dict(rag_good_example)
        docs = [h.get("doc_id") for h in json.loads(g["rag_hits_json"] or "[]")]
        md.append(
            f"- **Récupération pertinente** (`{g['run_id']}`, J{g['day']} tick {g['tick']}) — "
            f"**{g['name']}** ({g['role']}, {g['district']}, `{g['model']}`) a retrouvé `{', '.join(docs)}` "
            f"→ camp **`{g['narrative']}`** : _{g['reasoning'][:220]}_"
        )
    if rag_misleading_example:
        b = dict(rag_misleading_example)
        docs = [h.get("doc_id") for h in json.loads(b["rag_hits_json"] or "[]")]
        md.append(
            f"- **Récupération trompeuse** (`{b['run_id']}`, J{b['day']} tick {b['tick']}) — "
            f"**{b['name']}** ({b['role']}, {b['district']}, `{b['model']}`) a retrouvé `{', '.join(docs)}` "
            f"(archive ancienne / tract du quartier bas) → camp **`{b['narrative']}`** : _{b['reasoning'][:220]}_"
        )

    md += [
        "",
        "## 4. Graphiques générés (`data/analyse/`)",
        "",
        "- `courbes_seird_comparaison.svg` : courbes $I(t)$ Baseline vs Multi-LLM vs SIR théorique",
        "- `emergence_recits_polarisation.svg` : consensus narratif, polarisation Nord/Sud et ouverture des étals",
        "- `sobriete_tokens_latence.svg` : consommation en tokens par configuration",
        "- `audit_rag_sources.svg` : distribution des sources documentaires Corvale rappelées",
    ]

    report_path = out_dir / "rapport_analyse.md"
    report_path.write_text("\n".join(md) + "\n", encoding="utf-8")
    conn.close()
    print(f"[ANALYSE] Fichiers générés dans {out_dir} :", flush=True)
    for fn in sorted(out_dir.iterdir()):
        print(f"  - {fn.name} ({fn.stat().st_size} octets)", flush=True)
    return report_path


if __name__ == "__main__":
    run_analysis()
