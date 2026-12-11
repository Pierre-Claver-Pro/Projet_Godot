"""Lanceur de campagnes expérimentales reproductibles (E1, E2, E4, E5, C5).

Exécute des runs contrôlés (mêmes seeds, mêmes événements injectés aux mêmes ticks)
pour comparer scientifiquement :
- baseline        : agents à règles sans LLM (0 token)
- baseline_aid    : baseline avec aide municipale aux commerçants
- llm_async       : multi-modèles hybride asynchrone (sans aide)
- llm_async_aid   : multi-modèles hybride asynchrone (avec aide aux commerçants)
- llm_sync        : multi-modèles hybride synchrone à barrière (C4 / C5)
- all_reasoning   : tout sur le modèle le plus lourd (benchmark sobriété E5)

Exemples (depuis fievre-grise-docker) :
  docker compose exec engine python run_experiments.py --configs baseline,baseline_aid --seeds 42,43,44,45,46 --ticks 180
  docker compose exec engine python run_experiments.py --configs llm_async,llm_async_aid,llm_sync,all_reasoning --seeds 42,43 --ticks 120 --gemini-fallback
"""
import argparse
import asyncio
import os
import time

import httpx

import engine
from history_store import HistoryStore


async def _check_groq_ok(client: httpx.AsyncClient) -> bool:
    prov = engine.PROVIDERS.get("groq", {})
    key = prov.get("key", "").strip()
    if not key:
        return False
    try:
        r = await client.get(f"{prov['url']}/models", headers={"Authorization": f"Bearer {key}"}, timeout=10)
        return r.status_code == 200
    except Exception:
        return False


def _configure_brains(config_name: str, use_gemini_fallback: bool) -> None:
    """Configure la répartition des cerveaux pour la config demandée."""
    if use_gemini_fallback:
        engine.BRAINS["gemini"] = {
            "provider": "gemini",
            "model": "gemini-flash-lite-latest",
            "max_tokens": 600,
            "reasoning_effort": "",
        }
        engine.BRAINS["groq"] = {
            "provider": "gemini",
            "model": "gemma-4-26b-a4b-it",
            "max_tokens": 600,
            "reasoning_effort": "",
        }
        engine.BRAINS["reasoning"] = {
            "provider": "gemini",
            "model": "gemini-3-flash-preview",
            "max_tokens": 900,
            "reasoning_effort": "",
        }

    if config_name == "all_reasoning":
        engine.BRAIN_BY_ROLE = {r: "reasoning" for r in engine.ROLES}
        engine.BRAIN_BY_ID = {}
    else:
        engine.BRAIN_BY_ROLE = {
            "commerçant": "gemini",
            "soignante": "gemini",
            "charismatique": "gemini",
            "ouvrier": "groq",
            "parent": "groq",
            "aîné": "groq",
        }
        engine.BRAIN_BY_ID = {7: "reasoning"}


async def run_one(
    client: httpx.AsyncClient,
    store: HistoryStore,
    config_name: str,
    seed: int,
    ticks: int,
    rumor_tick: int,
    official_tick: int,
    use_gemini_fallback: bool,
    save_snapshots: bool,
) -> dict:
    _configure_brains(config_name, use_gemini_fallback)
    is_baseline = config_name.startswith("baseline")
    merchant_aid = config_name.endswith("_aid")
    exec_mode = "sync" if config_name == "llm_sync" else "async"

    # Pour la campagne headless, on accélère les déclencheurs sans changer la dynamique SEIRD
    engine.RUN_TAG = config_name
    t_wall_0 = time.monotonic()

    sim = engine.Sim(
        client,
        baseline=is_baseline,
        seed=seed,
        merchant_aid=merchant_aid,
        exec_mode=exec_mode,
    )
    snap0 = sim.snapshot()
    if save_snapshots:
        store.save_snapshot(snap0)

    # Avance exactement `ticks` pas de simulation contrôlés
    for step_idx in range(1, ticks + 1):
        if rumor_tick > 0 and step_idx == rumor_tick:
            sim.inject_rumor("l'eau du puits du quartier bas est contaminée")
        if official_tick > 0 and step_idx == official_tick:
            sim.official_message(
                "la fièvre grise passe par les contacts rapprochés, pas par l'eau du puits ; isolez-vous si vous êtes malade"
            )

        sim.step()

        # En mode sync, attendre la fin de la barrière avant d'avancer au tick suivant
        if sim.sync_waiting and sim.sync_task is not None:
            await sim.sync_task
        elif not is_baseline:
            # En mode async, laisse tourner brièvement la boucle d'événements pour que les appels LLM progressent
            await asyncio.sleep(0.08 if engine.EXEC_MODE == "async" else 0.01)

        snap = sim.snapshot()
        if save_snapshots and (step_idx % 2 == 0 or step_idx == ticks):
            store.save_snapshot(snap)

        # Ingest direct des métriques si Kafka est coupé
        if not engine.EVENT_BUS.connected and (step_idx % max(1, engine.KAFKA_METRICS_EVERY) == 0 or step_idx == ticks):
            counts = {k: sum(1 for a in sim.agents if a["health"] == k) for k in "SEIRD"}
            at_home = sum(
                1 for a in sim.living()
                if a["place"] == "maison" or (a["place"] == "dispensaire" and a["role"] == "soignante")
            )
            store.ingest_kafka_record(
                topic="fievre.metriques",
                partition=0,
                offset=int(time.time() * 1000) + step_idx,
                record={
                    "schema_version": engine.SCHEMA_VERSION,
                    "run_id": sim.run_id,
                    "mode": sim.mode,
                    "exec_mode": sim.exec_mode,
                    "seed": sim.seed,
                    "event_type": "tick_metrics",
                    "ts_utc": "",
                    "sim_time_emitted": round(sim.t, 2),
                    "sim_time_processed": round(sim.t, 2),
                    "tick": sim.tick,
                    "day": sim.day,
                    "phase": sim.phase(),
                    "clock": sim.clock(),
                    "agent_id": None,
                    "payload": {
                        "seird": counts,
                        "at_home": at_home,
                        "ref_seird": {k: round(v, 3) for k, v in sim.ref.items()},
                        "indicators": sim.indicators(),
                        "messages_total": sim.msg_total,
                        "tokens_total": snap["tokens_total"],
                        "tokens_by_model": snap["tokens"]["by_model"],
                    },
                },
            )

    # Attendre brièvement les tâches LLM async encore en vol à la fin du run
    if sim.tasks:
        pending = list(sim.tasks)
        try:
            await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), timeout=15.0)
        except asyncio.TimeoutError:
            sim.stop()

    # Forcer un dernier snapshot + métrique finale
    final_snap = sim.snapshot()
    if save_snapshots:
        store.save_snapshot(final_snap)
    sim.stop()

    wall = round(time.monotonic() - t_wall_0, 2)
    ind = final_snap["indicators"]
    seird = {k: sum(1 for a in sim.agents if a["health"] == k) for k in "SEIRD"}
    summary = {
        "config": config_name,
        "run_id": sim.run_id,
        "seed": seed,
        "ticks": ticks,
        "wall_sec": wall,
        "seird": seird,
        "tokens_total": final_snap["tokens_total"],
        "llm_calls": ind["llm_calls"],
        "llm_errors": ind["llm_errors"],
        "dominant_narrative": ind["dominant_narrative"],
        "narrative_consensus": ind["narrative_consensus"],
        "commercant_open_rate": ind["commercant_open_rate"],
        "avg_sim_lag_sec": ind["avg_decision_sim_lag_sec"],
    }
    print(
        f"[EXP DONE] {config_name:14} seed={seed} | {wall:5.1f}s réels | SEIRD={seird} | "
        f"récit={ind['dominant_narrative']}({int(ind['narrative_consensus']*100)}%) | "
        f"étals={int(ind['commercant_open_rate']*100)}% | tok={final_snap['tokens_total']} | "
        f"calls={ind['llm_calls']} err={ind['llm_errors']}",
        flush=True,
    )
    return summary


async def main_async(args):
    configs = [c.strip() for c in args.configs.split(",") if c.strip()]
    seeds = [int(s.strip()) for s in args.seeds.split(",") if s.strip()]

    store = HistoryStore()
    await engine.EVENT_BUS.start()

    async with httpx.AsyncClient() as client:
        use_fb = args.gemini_fallback
        if not use_fb and any(not c.startswith("baseline") for c in configs):
            groq_ok = await _check_groq_ok(client)
            if not groq_ok:
                print(
                    "[EXP] Groq API indisponible (401) -> activation automatique du fallback multi-modèles Gemini/Gemma "
                    "(gemini-flash-lite-latest + gemma-4-26b-a4b-it + gemini-3-flash-preview).",
                    flush=True,
                )
                use_fb = True

        # Calibrer THINK_EVERY_SEC pour que les runs LLM courts produisent des décisions comparables
        if args.think_every > 0:
            engine.THINK_EVERY_SEC = float(args.think_every)
            engine.THINK_MIN_SEC = min(engine.THINK_MIN_SEC, float(args.think_every) * 0.5)
        if args.sync_every > 0:
            engine.SYNC_EVERY_SIM_SEC = float(args.sync_every)

        results = []
        for cfg in configs:
            for seed in seeds:
                res = await run_one(
                    client=client,
                    store=store,
                    config_name=cfg,
                    seed=seed,
                    ticks=args.ticks,
                    rumor_tick=args.rumor_tick,
                    official_tick=args.official_tick,
                    use_gemini_fallback=use_fb,
                    save_snapshots=not args.no_snapshots,
                )
                results.append(res)

    # Flush Kafka pour que le sink SQLite consomme tout
    await asyncio.sleep(1.5)
    await engine.EVENT_BUS.stop()
    store.close()
    print(f"\n[EXP] Campagne terminée : {len(results)} run(s) exécuté(s).", flush=True)


def main():
    p = argparse.ArgumentParser(description="Campagne d'expériences reproductibles Fièvre Grise")
    p.add_argument(
        "--configs",
        default="baseline,baseline_aid,llm_async,llm_async_aid,llm_sync,all_reasoning",
        help="Configurations séparées par des virgules",
    )
    p.add_argument("--seeds", default="42,43,44,45,46", help="Graines séparées par des virgules")
    p.add_argument("--ticks", type=int, default=180, help="Nombre de ticks simulés par run (180 = 1 jour)")
    p.add_argument("--rumor-tick", type=int, default=35, help="Tick d'injection de rumeur (0=désactivé)")
    p.add_argument("--official-tick", type=int, default=90, help="Tick du message officiel (0=désactivé)")
    p.add_argument("--think-every", type=float, default=60.0, help="Intervalle simulé entre réflexions LLM (async)")
    p.add_argument("--sync-every", type=float, default=60.0, help="Intervalle simulé entre barrières sync")
    p.add_argument("--gemini-fallback", action="store_true", help="Utiliser Gemini+Gemma si Groq indisponible")
    p.add_argument("--no-snapshots", action="store_true", help="Ne pas stocker les snapshots E3")
    args = p.parse_args()
    asyncio.run(main_async(args))


if __name__ == "__main__":
    main()
