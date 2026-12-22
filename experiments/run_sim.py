"""Tek bir simülasyon koşusu: senaryo x seed x mod.

Kullanım:
    python experiments/run_sim.py --scenario normal --seed 1 --mode fixed
    python experiments/run_sim.py --scenario surge --seed 2 --mode fixed --program main_long   # teşhis için

Çıktı klasörü: results/runs/<senaryo>_<mod>_<seed>/
    tripinfo.xml  her aracın yolculuk özeti (SUMO)
    stats.xml     SUMO genel istatistikleri (teleport, çarpışma ...)
    run.json      TraCI ile ölçülen kavşak kuyrukları, throughput ve koşu bilgileri
"""
import argparse
import json
import sys
import time
from pathlib import Path

import traci

sys.path.insert(0, str(Path(__file__).resolve().parent))
import config  # noqa: E402
import network  # noqa: E402


def parse_args(cfg):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", required=True, choices=config.as_list(cfg["SCENARIOS"]))
    ap.add_argument("--seed", required=True, type=int)
    ap.add_argument("--mode", default="fixed", choices=["fixed"])
    ap.add_argument("--program", default=None,
                    help="Tüm kavşaklarda zorlanacak statik program (varsayılan FIXED_PROGRAM)")
    ap.add_argument("--gui", action="store_true", help="sumo-gui ile aç")
    return ap.parse_args()


def main():
    cfg = config.load()
    args = parse_args(cfg)
    tls = config.tls_map(cfg)
    program = args.program or cfg["FIXED_PROGRAM"]
    if program not in config.as_list(cfg["TLS_PROGRAMS"]):
        sys.exit(f"Bilinmeyen program: {program}")

    demand_end = float(cfg["DEMAND_END"])
    max_end = float(cfg["SIM_MAX_END"])
    route = config.path(cfg, "ROUTE_DIR") / f"{args.scenario}_{args.seed}.rou.xml.gz"
    if not route.exists():
        sys.exit(f"Rota dosyası yok: {route}  (önce experiments/gen_routes.sh)")

    tag = args.mode if args.program is None else f"{args.mode}-{program}"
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

    net = network.load_net(config.path(cfg, "SUMO_NET"))
    rng = float(cfg["QUEUE_RANGE_M"])
    lanes = {name: network.approach_lanes(net, tid, rng) for name, tid in tls.items()}
    peak_begin, peak_end = float(cfg["PEAK_BEGIN"]), float(cfg["PEAK_END"])
    queue_sum = {name: 0.0 for name in tls}     # araç·saniye (1 sn adımda kuyruk toplamı)
    queue_peak = {name: 0.0 for name in tls}    # aynı toplam, yalnız yoğun dönem penceresinde
    queue_max = {name: 0 for name in tls}
    arrived_total = arrived_in_demand = teleports = steps = 0

    while traci.simulation.getMinExpectedNumber() > 0 and traci.simulation.getTime() < max_end:
        traci.simulationStep()
        steps += 1
        now = traci.simulation.getTime()
        arrived = traci.simulation.getArrivedNumber()
        arrived_total += arrived
        if now <= demand_end:
            arrived_in_demand += arrived
        teleports += traci.simulation.getStartingTeleportNumber()
        for name, ls in lanes.items():
            q = sum(traci.lane.getLastStepHaltingNumber(l) for l in ls)
            queue_sum[name] += q
            if peak_begin < now <= peak_end:
                queue_peak[name] += q
            queue_max[name] = max(queue_max[name], q)

    end_time = traci.simulation.getTime()
    unfinished = traci.simulation.getMinExpectedNumber()
    traci.close()
    wall = time.time() - t0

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
        "wall_seconds": round(wall, 1), "steps_per_second": round(steps / wall, 1),
    }
    (out / "run.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f"{out.name}: bitiş {end_time:.0f} sn, bitmeyen {unfinished}, teleport {teleports}, "
          f"kuyruk ort {' '.join(f'{k}={v:.1f}' for k, v in result['queue_mean'].items())}, {wall:.0f} sn sürdü")


if __name__ == "__main__":
    main()
