"""Config'deki tüm senaryo x seed koşularını verilen modda paralel çalıştırır.

Kullanım:
    python experiments/run_all.py --mode fixed            # 3 senaryo x 3 seed = 9 koşu
    python experiments/run_all.py --mode adaptive         # aynı 9 koşu, adaptif kontrol
    python experiments/run_all.py --mode fixed --jobs 4
"""
import argparse
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import config  # noqa: E402

RUN_SIM = Path(__file__).resolve().parent / "run_sim.py"


def run_one(scenario, seed, mode):
    cmd = [sys.executable, str(RUN_SIM), "--scenario", scenario, "--seed", str(seed), "--mode", mode]
    p = subprocess.run(cmd, capture_output=True, text=True)
    last = p.stdout.strip().splitlines()[-1] if p.stdout.strip() else ""
    return scenario, seed, p.returncode, last or p.stderr.strip()[-500:]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="fixed", choices=["fixed", "adaptive"])
    ap.add_argument("--jobs", type=int, default=os.cpu_count())
    args = ap.parse_args()

    cfg = config.load()
    jobs = [(sc, int(s)) for sc in config.as_list(cfg["SCENARIOS"]) for s in config.as_list(cfg["SEEDS"])]
    print(f"{len(jobs)} koşu başlıyor (mod={args.mode}, paralel={args.jobs})")
    failed = 0
    with ThreadPoolExecutor(max_workers=args.jobs) as ex:
        for sc, seed, rc, msg in ex.map(lambda j: run_one(j[0], j[1], args.mode), jobs):
            failed += rc != 0
            print(f"  [{'OK ' if rc == 0 else 'HATA'}] {msg}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
