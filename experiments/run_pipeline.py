"""Adaptif koşuları Docker hattı (Kafka + Spark + controller) üzerinden sırayla çalıştırır.

Kullanım:
    python experiments/run_pipeline.py                         # config'deki tüm senaryo x seed (9 koşu)
    python experiments/run_pipeline.py --scenario surge --seed 1
    python experiments/run_pipeline.py --resume                # system.json'u olan koşuları atla

Her koşu için:
  1) docker compose run sumo  ->  results/runs/<senaryo>_pipeline_<seed>/ (tripinfo, stats, run.json)
  2) ClickHouse'tan koşunun sistem metrikleri -> system.json
       uçtan uca gecikme, Spark gecikmesi ve işleme hızı, akış sürekliliği
  3) Spark'ın pencere göstergeleri -> indicators.csv (prototiple aynı biçim; grafikler için)

Koşular sıralıdır: Spark'ın watermark'ı tüm koşular için ortaktır; paralel koşulardan biri geride
kalırsa kayıtları geç sayılıp atılabilir.
"""
import argparse
import csv
import json
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from common import config  # noqa: E402
from common.clickhouse import ClickHouse  # noqa: E402

INFRA = ["kafka", "kafka-init", "clickhouse", "spark", "controller", "grafana"]


def compose(*args, **kw):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, text=True, **kw)


def ensure_stack():
    compose("up", "-d", *INFRA, check=True, capture_output=True)
    end = time.time() + 300
    while time.time() < end:
        st = compose("ps", "--format", "{{.Service}} {{.Health}}", capture_output=True).stdout
        if "spark healthy" in st and "clickhouse healthy" in st:
            return
        time.sleep(3)
    raise TimeoutError("Spark/ClickHouse sağlıklı duruma gelmedi")


def run_one(scenario, seed):
    t0 = time.time()
    p = compose("run", "--rm", "-e", f"RUN_SCENARIO={scenario}", "-e", f"RUN_SEED={seed}", "sumo",
                capture_output=True)
    out = p.stdout + p.stderr
    m = re.search(r"run_id=(\S+)", out)
    if p.returncode != 0 or not m:
        raise RuntimeError(f"{scenario} seed={seed} başarısız:\n{out[-2000:]}")
    summary = [line for line in out.splitlines() if "_pipeline_" in line]
    print(f"  {summary[-1] if summary else ''}  ({time.time() - t0:.0f} sn)", flush=True)
    return m.group(1)


def one(ch, sql):
    rows = ch.query(sql)
    return rows[0] if rows else {}


def system_metrics(ch, run_id, slide):
    q = f"run_id = '{run_id}'"
    run = one(ch, f"SELECT min(at) AS start, max(at) AS end, max(raw_records) AS raw_records, "
                  f"max(sim_time) AS sim_end FROM traffic.runs WHERE {q}")
    lat = one(ch, f"SELECT count() AS commands, avg(pipeline_ms) AS pipeline_ms_mean, "
                  f"quantile(0.95)(pipeline_ms) AS pipeline_ms_p95, max(pipeline_ms) AS pipeline_ms_max, "
                  f"avg(e2e_ms) AS e2e_ms_mean, max(e2e_ms) AS e2e_ms_max, avg(wait_cycle_sim) AS wait_cycle_sim_mean "
                  f"FROM traffic.control_applied WHERE {q}")
    spk = one(ch, f"SELECT count() AS windows, "
                  f"avg(dateDiff('millisecond', last_produced_at, emitted_at)) AS spark_lag_ms_mean, "
                  f"quantile(0.95)(dateDiff('millisecond', last_produced_at, emitted_at)) AS spark_lag_ms_p95 "
                  f"FROM traffic.indicators WHERE {q}")
    # Akış sürekliliği: her kavşakta ardışık pencereler arasında SLIDE'dan büyük boşluk var mı
    gaps = ch.query(f"SELECT tls, count() AS n, min(window_end_sim) AS first, max(window_end_sim) AS last, "
                    f"max(gap) AS max_gap FROM (SELECT tls, window_end_sim, "
                    f"window_end_sim - lagInFrame(window_end_sim, 1, window_end_sim) "
                    f"OVER (PARTITION BY tls ORDER BY window_end_sim) AS gap "
                    f"FROM traffic.indicators WHERE {q}) GROUP BY tls")
    expected = sum(round((g["last"] - g["first"]) / slide) + 1 for g in gaps)
    thr = one(ch, f"SELECT avg(input_rows_per_sec) AS spark_in_rps, avg(processed_rows_per_sec) AS spark_proc_rps, "
                  f"max(processed_rows_per_sec) AS spark_proc_rps_max FROM traffic.spark_progress "
                  f"WHERE at BETWEEN '{run['start']}' AND '{run['end']}' AND input_rows > 0")
    return {"run_id": run_id, **run, **lat, **spk, **thr,
            "windows_expected": expected,
            "continuity": spk["windows"] / expected if expected else 0.0,
            "max_window_gap_sim": max((g["max_gap"] for g in gaps), default=0)}


def export_indicators(ch, run_id, path):
    rows = ch.query(f"SELECT * FROM traffic.indicators WHERE run_id = '{run_id}' ORDER BY window_end_sim, tls")
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["time", "tls", "group", "queue", "queue_per_lane", "wait_mean", "speed_mean",
                    "occupancy", "program", "level", "want"])
        for r in rows:
            for g in ("main", "side"):
                w.writerow([round(r["window_end_sim"]), r["tls"], g, round(r[f"{g}_queue"], 2),
                            round(r[f"{g}_qpl"], 2), round(r[f"{g}_wait"], 1), round(r[f"{g}_speed"], 2),
                            round(r[f"{g}_occupancy"], 1), r["program"], r[f"{g}_level"], ""])


def main():
    cfg = config.load()
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", choices=config.as_list(cfg["SCENARIOS"]))
    ap.add_argument("--seed", type=int)
    ap.add_argument("--resume", action="store_true",
                    help="tamamlanmış koşuları atla; simülasyonu bitmiş ama metrikleri eksik olanları tamamla")
    args = ap.parse_args()
    scenarios = [args.scenario] if args.scenario else config.as_list(cfg["SCENARIOS"])
    seeds = [args.seed] if args.seed else [int(s) for s in config.as_list(cfg["SEEDS"])]

    # Ana makineden ClickHouse'a erişim (compose 8123'ü dışarı açar)
    cfg["CLICKHOUSE_URL"] = "http://localhost:8123"
    ch = ClickHouse(cfg)
    print("hat ayağa kaldırılıyor ...", flush=True)
    ensure_stack()
    ch.wait_ready()

    runs_dir = config.path(cfg, "RESULTS_DIR") / "runs"
    jobs = [(sc, s) for sc in scenarios for s in seeds]
    print(f"{len(jobs)} pipeline koşusu (SIM_SPEED={cfg['SIM_SPEED']}), sırayla", flush=True)
    for i, (sc, seed) in enumerate(jobs, 1):
        d = runs_dir / f"{sc}_pipeline_{seed}"
        print(f"[{i}/{len(jobs)}] {sc} seed={seed}", flush=True)
        meta = d / "run.json"
        if args.resume and (d / "system.json").exists():
            print("  tamamlanmış, atlandı", flush=True)
            continue
        if args.resume and meta.exists() and json.loads(meta.read_text())["run_id"]:
            run_id = json.loads(meta.read_text())["run_id"]
            print(f"  simülasyon bitmiş ({run_id}), metrikler tamamlanıyor", flush=True)
        else:
            run_id = run_one(sc, seed)
            time.sleep(3)   # son ClickHouse yazımları
        sysm = system_metrics(ch, run_id, int(cfg["SLIDE_SEC"]))
        (d / "system.json").write_text(json.dumps(sysm, indent=2, default=str), encoding="utf-8")
        export_indicators(ch, run_id, d / "indicators.csv")
        print(f"  gecikme ort {sysm['pipeline_ms_mean'] or 0:.0f} ms, süreklilik {sysm['continuity']:.3f}, "
              f"Spark {sysm['spark_proc_rps'] or 0:.0f} kayıt/sn", flush=True)


if __name__ == "__main__":
    main()
