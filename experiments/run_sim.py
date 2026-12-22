"""Tek bir simülasyon koşusu: senaryo x seed x mod.

Kullanım:
    python experiments/run_sim.py --scenario normal --seed 1 --mode fixed
    python experiments/run_sim.py --scenario surge --seed 1 --mode adaptive
    python experiments/run_sim.py --scenario surge --seed 2 --mode fixed --program main_long   # teşhis için

Modlar:
    fixed     tüm simülasyon boyunca FIXED_PROGRAM
    adaptive  FIXED_PROGRAM ile başlar; controller/logic.py pencere göstergelerine göre plan seçer,
              karar bir sonraki çevrim başında (faz 0'a girerken) uygulanır. Kafka'sız prototip.
    pipeline  Docker hattı: ham ölçümler Kafka'ya (TOPIC_RAW) yazılır, pencereleri Spark hesaplar,
              kararı controller servisi verir; komutlar TOPIC_COMMANDS'tan okunup aynı şekilde
              çevrim başında uygulanır. Simülasyon SIM_SPEED hızına sabitlenir.

Çıktı klasörü: results/runs/<senaryo>_<mod>_<seed>/
    tripinfo.xml    her aracın yolculuk özeti (SUMO)
    stats.xml       SUMO genel istatistikleri (teleport, çarpışma ...)
    indicators.csv  pencere göstergeleri: kavşak x grup (ana/yan) x pencere
    control_log.csv adaptif modda karar ve uygulama olayları
    run.json        kavşak kuyrukları, throughput, plan değişikliği sayısı, koşu bilgileri
"""
import argparse
import csv
import json
import sys
import time
from pathlib import Path

import traci
from traci import constants as tc

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import config, indicators, network  # noqa: E402
from controller.logic import JunctionController, Thresholds  # noqa: E402


def parse_args(cfg):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", required=True, choices=config.as_list(cfg["SCENARIOS"]))
    ap.add_argument("--seed", required=True, type=int)
    ap.add_argument("--mode", default="fixed", choices=["fixed", "adaptive", "pipeline"])
    ap.add_argument("--program", default=None,
                    help="fixed modda tüm kavşaklarda zorlanacak statik program (teşhis)")
    ap.add_argument("--tag", default=None, help="çıktı klasörü için mod etiketi (eşik denemeleri)")
    ap.add_argument("--gui", action="store_true", help="sumo-gui ile aç")
    return ap.parse_args()


def main():
    cfg = config.load()
    args = parse_args(cfg)
    tls = config.tls_map(cfg)
    base = cfg["FIXED_PROGRAM"]
    program = args.program or base
    if program not in config.as_list(cfg["TLS_PROGRAMS"]):
        sys.exit(f"Bilinmeyen program: {program}")
    if args.mode != "fixed" and args.program:
        sys.exit("--program yalnız fixed modda kullanılır")

    demand_end = float(cfg["DEMAND_END"])
    max_end = float(cfg["SIM_MAX_END"])
    route = config.path(cfg, "ROUTE_DIR") / f"{args.scenario}_{args.seed}.rou.xml.gz"
    if not route.exists():
        sys.exit(f"Rota dosyası yok: {route}  (önce experiments/gen_routes.sh)")

    tag = args.tag or (args.mode if args.program is None else f"{args.mode}-{program}")
    out = config.path(cfg, "RESULTS_DIR") / "runs" / f"{args.scenario}_{tag}_{args.seed}"
    out.mkdir(parents=True, exist_ok=True)

    cmd = [
        "sumo-gui" if args.gui else "sumo",
        "-c", str(config.path(cfg, "SUMO_CFG")),
        "-r", str(route),
        "-a", str(config.path(cfg, "TLS_ADDITIONAL")),   # wizard'ın edgeData çıktısını devre dışı bırakır
        "--seed", str(args.seed),
        "--end", str(max_end),
        "--time-to-teleport", cfg["TIME_TO_TELEPORT"],
        "--tripinfo-output", str(out / "tripinfo.xml"),
        "--tripinfo-output.write-unfinished", "true",
        "--statistic-output", str(out / "stats.xml"),
        "--no-step-log", "true", "--verbose", "false", "--duration-log.statistics", "false",
        "--no-warnings", "true",   # teleport/çarpışma sayıları yine stats.xml içinde
    ]
    t0 = time.time()
    traci.start(cmd)

    # Her iki modda da başlangıç: wizard'ın actuated programı yerine sabit plan
    for tid in tls.values():
        traci.trafficlight.setProgram(tid, program)

    # --- ölçüm hazırlığı ---
    net = network.load_net(config.path(cfg, "SUMO_NET"))
    rng = float(cfg["QUEUE_RANGE_M"])
    main_ph = [int(x) for x in config.as_list(cfg["TLS_MAIN_PHASE"])]
    side_ph = [int(x) for x in config.as_list(cfg["TLS_SIDE_PHASE"])]
    groups = {name: indicators.build_groups(net, tid, base, main_ph[i], side_ph[i], rng)
              for i, (name, tid) in enumerate(tls.items())}
    sampler = indicators.JunctionSampler(groups)
    agg = indicators.WindowAggregator(int(cfg["WINDOW_SEC"]), int(cfg["SLIDE_SEC"]))

    lanes = {name: network.approach_lanes(net, tid, rng) for name, tid in tls.items()}   # metrik kuyruğu
    for ls in lanes.values():
        for lane in ls:
            traci.lane.subscribe(lane, indicators.LANE_VARS)

    # --- kontrol hazırlığı ---
    adaptive = args.mode == "adaptive"
    bridge = None
    if args.mode == "pipeline":
        from producer.bridge import PipelineBridge
        bridge = PipelineBridge(cfg, args.scenario, args.seed, tls)
        print(f"run_id={bridge.run_id}", flush=True)
    if adaptive:
        th = Thresholds.from_cfg(cfg)
        ctrls = {name: JunctionController(name, th) for name in tls}
    pending = {}                                    # kavşak -> karar (çevrim başını bekliyor)
    prev_phase = {name: traci.trafficlight.getPhase(tid) for name, tid in tls.items()}
    current = {name: program for name in tls}
    plan_seconds = {name: {} for name in tls}      # kavşak -> {program: saniye}
    events = []

    peak_begin, peak_end = float(cfg["PEAK_BEGIN"]), float(cfg["PEAK_END"])
    queue_sum = {name: 0.0 for name in tls}     # araç·saniye (1 sn adımda kuyruk toplamı)
    queue_peak = {name: 0.0 for name in tls}    # aynı toplam, yalnız yoğun dönem penceresinde
    queue_max = {name: 0 for name in tls}
    arrived_total = arrived_in_demand = teleports = steps = 0

    ind_file = open(out / "indicators.csv", "w", newline="", encoding="utf-8")
    ind_w = csv.writer(ind_file)
    ind_w.writerow(["time", "tls", "group", "queue", "queue_per_lane", "wait_mean", "speed_mean",
                    "occupancy", "program", "level", "want"])

    while traci.simulation.getMinExpectedNumber() > 0 and traci.simulation.getTime() < max_end:
        traci.simulationStep()
        steps += 1
        now = traci.simulation.getTime()
        arrived = traci.simulation.getArrivedNumber()
        arrived_total += arrived
        if now <= demand_end:
            arrived_in_demand += arrived
        teleports += traci.simulation.getStartingTeleportNumber()

        res = traci.lane.getAllSubscriptionResults()
        for name, ls in lanes.items():
            q = sum(res[l][tc.LAST_STEP_VEHICLE_HALTING_NUMBER] for l in ls)
            queue_sum[name] += q
            if peak_begin < now <= peak_end:
                queue_peak[name] += q
            queue_max[name] = max(queue_max[name], q)
            plan_seconds[name][current[name]] = plan_seconds[name].get(current[name], 0) + 1

        # --- göstergeler (pencere) ve karar ---
        samples = sampler.sample()
        if bridge:
            # ham ölçüm Kafka'ya; pencereyi Spark, kararı controller servisi verir
            bridge.publish(now, samples, current)
            for cmd in bridge.poll_commands():
                pending[cmd["tls"]] = cmd
                events.append({**cmd, "event": "decided"})
            bridge.pace(now)
        agg.add(now, samples)
        if not bridge and agg.due(int(now)):
            ind = agg.summarize()
            for name in tls:
                levels = {}
                if adaptive:
                    levels, decision = ctrls[name].update(now, ind[(name, "main")], ind[(name, "side")])
                    if decision:
                        pending[name] = decision
                        events.append({**decision, "event": "decided"})
                for g in indicators.GROUPS:
                    r = ind[(name, g)]
                    ind_w.writerow([int(now), name, g, round(r["queue"], 2), round(r["queue_per_lane"], 2),
                                    round(r["wait_mean"], 1), round(r["speed_mean"], 2), round(r["occupancy"], 1),
                                    current[name], levels.get(g, ""), levels.get("want", "")])

        # --- karar uygulama: yalnız çevrim başında (eski plan son sarıyı bitirip faz 0'a girerken) ---
        for name, tid in tls.items():
            ph = traci.trafficlight.getPhase(tid)
            if name in pending and ph == 0 and prev_phase[name] != 0:
                d = pending.pop(name)
                traci.trafficlight.setProgram(tid, d["to"])
                traci.trafficlight.setPhase(tid, 0)
                current[name] = d["to"]
                if bridge:
                    bridge.log_applied(d, now)
                events.append({**d, "event": "applied", "applied_at": now,
                               "wait_for_cycle_s": now - d["time"]})
            prev_phase[name] = ph

    end_time = traci.simulation.getTime()
    unfinished = traci.simulation.getMinExpectedNumber()
    traci.close()
    if bridge:
        bridge.close(end_time)
    ind_file.close()
    wall = time.time() - t0

    if events:
        keys = list(dict.fromkeys(k for e in events for k in e))
        with open(out / "control_log.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=keys)
            w.writeheader()
            w.writerows(events)

    # Kuyruk ortalaması sabit bir pencereye bölünür: [0, SIM_MAX_END]. Ağ erken boşalırsa
    # kalan süre sıfır kuyruk sayılır; böylece modlar arası karşılaştırma aynı payda ile yapılır.
    result = {
        "scenario": args.scenario, "seed": args.seed, "mode": tag, "program": program,
        "end_time": end_time, "unfinished": unfinished, "teleports": teleports,
        "arrived_total": arrived_total,
        "throughput_demand_vph": arrived_in_demand * 3600.0 / demand_end,
        "queue_mean": {k: v / max_end for k, v in queue_sum.items()},
        "queue_max": queue_max,
        "queue_peak_mean": {k: v / (peak_end - peak_begin) for k, v in queue_peak.items()},
        "queue_lanes": {k: len(v) for k, v in lanes.items()},
        "groups": {n: {g: gs[g]["edges"] for g in gs} for n, gs in groups.items()},
        "switches": sum(1 for e in events if e["event"] == "applied"),
        "run_id": bridge.run_id if bridge else None,
        "plan_seconds": plan_seconds,
        "wall_seconds": round(wall, 1), "steps_per_second": round(steps / wall, 1),
    }
    (out / "run.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"{out.name}: bitiş {end_time:.0f} sn, bitmeyen {unfinished}, teleport {teleports}, "
          f"değişiklik {result['switches']}, "
          f"kuyruk ort {' '.join(f'{k}={v:.1f}' for k, v in result['queue_mean'].items())}, {wall:.0f} sn sürdü")


if __name__ == "__main__":
    main()
