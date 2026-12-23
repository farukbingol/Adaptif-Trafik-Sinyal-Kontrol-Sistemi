"""results/runs/ altındaki koşuları okuyup metrik tabloları üretir.

Çıktılar:
    results/summary_runs.csv      her koşu için bir satır
    results/summary_scenarios.csv senaryo x mod bazında seed ortalaması (± std)
    results/improvement.csv       adaptif modların sabit zamanlıya göre yüzde iyileşmesi (seed ortalamaları üzerinden)
    results/system_metrics.csv    Docker hattı (pipeline) koşularının sistem metrikleri, senaryo bazında

Modlar:
    fixed     sabit zamanlı (baseline)
    pipeline  adaptif kontrol, Kafka + Spark + controller hattı üzerinden (asıl sistem)
    adaptive  aynı kontrol mantığı, Kafka'sız prototip (karşılaştırma/doğrulama için)

Metrikler (yalnız yolculuğunu tamamlayan araçlar üzerinden):
    wait_s        ortalama bekleme süresi (hız < 0.1 m/s geçen süre)
    travel_s      ortalama seyahat süresi
    time_loss_s   serbest akışa göre ortalama zaman kaybı
    stops         araç başına ortalama duruş sayısı
    speed_kmh     ortalama hız (rota uzunluğu / seyahat süresi)
    throughput_vph talep süresi içinde ağdan çıkan araç / saat
    queue_mean    3 kavşağın ortalama kuyruk uzunluğu (araç), [0, SIM_MAX_END] penceresi
    queue_peak    aynı gösterge, yalnız yoğun dönem [PEAK_BEGIN, PEAK_END]

Sistem metrikleri (yalnız pipeline; system.json, experiments/run_pipeline.py yazar):
    pipeline_ms     ham kaydın SUMO'da üretilmesinden komutun SUMO'ya ulaşmasına (gerçek zaman)
    e2e_ms          aynı başlangıçtan planın SUMO'da uygulanmasına (çevrim başı beklemesi dahil)
    spark_lag_ms    penceredeki son ham kayıttan Spark'ın pencereyi yayımlamasına
    raw_rps         SUMO'nun Kafka'ya yazdığı ham kayıt / saniye
    spark_proc_rps  Spark'ın mikro-batch işleme hızı (kayıt / saniye)
    continuity      yayımlanan pencere / beklenen pencere (1.0 = boşluksuz akış)
"""
import csv
import json
import statistics
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import config  # noqa: E402

METRICS = ["wait_s", "travel_s", "time_loss_s", "stops", "speed_kmh", "throughput_vph",
           "queue_mean", "queue_peak", "queue_max", "unfinished", "teleports", "collisions", "switches"]
SYSTEM = ["pipeline_ms_mean", "pipeline_ms_p95", "pipeline_ms_max", "e2e_ms_mean", "spark_lag_ms_mean",
          "spark_lag_ms_p95", "raw_rps", "spark_in_rps", "spark_proc_rps", "spark_proc_rps_max",
          "windows", "continuity", "max_window_gap_sim", "commands"]


def run_metrics(run_dir):
    meta = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))
    trips = list(ET.parse(run_dir / "tripinfo.xml").getroot().iter("tripinfo"))
    done = [t for t in trips if float(t.get("arrival")) >= 0]

    def mean(attr):
        return statistics.fmean(float(t.get(attr)) for t in done)

    stats = ET.parse(run_dir / "stats.xml").getroot()
    row = {
        "scenario": meta["scenario"], "mode": meta["mode"], "seed": meta["seed"],
        "vehicles": len(trips), "finished": len(done),
        "wait_s": mean("waitingTime"), "travel_s": mean("duration"),
        "time_loss_s": mean("timeLoss"), "stops": mean("waitingCount"),
        "speed_kmh": statistics.fmean(float(t.get("routeLength")) / float(t.get("duration")) * 3.6
                                      for t in done if float(t.get("duration")) > 0),
        "throughput_vph": meta["throughput_demand_vph"],
        "queue_mean": statistics.fmean(meta["queue_mean"].values()),
        "queue_peak": statistics.fmean(meta["queue_peak_mean"].values()),
        "queue_max": max(meta["queue_max"].values()),
        "unfinished": meta["unfinished"],
        "switches": meta.get("switches", 0),
        "teleports": int(stats.find("teleports").get("total")),
        "collisions": int(stats.find("safety").get("collisions")),
    }
    for name, q in meta["queue_mean"].items():
        row[f"queue_{name}"] = q
    sys_file = run_dir / "system.json"
    if sys_file.exists():
        sm = json.loads(sys_file.read_text(encoding="utf-8"))
        sm["raw_rps"] = sm["raw_records"] / meta["wall_seconds"] if meta.get("wall_seconds") else None
        for k in SYSTEM:
            row[k] = sm.get(k)
    return row


def main():
    cfg = config.load()
    res = config.path(cfg, "RESULTS_DIR")
    rows = [run_metrics(d) for d in sorted((res / "runs").glob("*_*_*")) if (d / "run.json").exists()]
    rows = [r for r in rows if "-" not in r["mode"]]   # teşhis koşularını (fixed-main_long vb.) atla
    if not rows:
        sys.exit("Sonuç yok: önce experiments/run_all.py çalıştırın")

    order = {s: i for i, s in enumerate(config.as_list(cfg["SCENARIOS"]))}
    mode_order = {"fixed": 0, "pipeline": 1, "adaptive": 2}
    rows.sort(key=lambda r: (order.get(r["scenario"], 99), mode_order.get(r["mode"], 9), r["seed"]))
    fields = list(dict.fromkeys(k for r in rows for k in r))
    with open(res / "summary_runs.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows({k: round(v, 3) if isinstance(v, float) else v for k, v in r.items()} for r in rows)

    groups = {}
    for r in rows:
        groups.setdefault((r["scenario"], r["mode"]), []).append(r)
    agg = []
    for (sc, mode), rs in groups.items():
        a = {"scenario": sc, "mode": mode, "n_seeds": len(rs)}
        for m in METRICS:
            vals = [r[m] for r in rs]
            a[m] = round(statistics.fmean(vals), 3)
            a[m + "_std"] = round(statistics.stdev(vals), 3) if len(vals) > 1 else 0.0
        agg.append(a)
    with open(res / "summary_scenarios.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(agg[0].keys()))
        w.writeheader()
        w.writerows(agg)

    hdr = f"{'senaryo':8s} {'mod':8s} {'bekleme':>14s} {'seyahat':>14s} {'duruş':>6s} {'hız':>6s} {'thr':>6s} {'kuyruk':>7s} {'yoğun k.':>8s} {'bitmeyen':>8s} {'tel':>4s} {'değ.':>5s}"
    print(hdr)
    print("-" * len(hdr))
    for a in agg:
        print(f"{a['scenario']:8s} {a['mode']:8s} {a['wait_s']:7.1f} ±{a['wait_s_std']:4.1f} sn "
              f"{a['travel_s']:7.1f} ±{a['travel_s_std']:4.1f} sn {a['stops']:6.2f} {a['speed_kmh']:6.1f} "
              f"{a['throughput_vph']:6.0f} {a['queue_mean']:7.2f} {a['queue_peak']:8.2f} {a['unfinished']:8.1f} {a['teleports']:4.1f} {a['switches']:5.1f}")
    write_improvement(agg, res)
    write_system(groups, res)
    print(f"\nYazıldı: summary_runs.csv, summary_scenarios.csv, improvement.csv, system_metrics.csv -> {res}")


def write_system(groups, res):
    rows = []
    for (sc, mode), rs in groups.items():
        if mode != "pipeline":
            continue
        a = {"scenario": sc, "n_runs": len(rs)}
        for k in SYSTEM:
            vals = [r[k] for r in rs if r.get(k) is not None]
            a[k] = round(statistics.fmean(vals), 3) if vals else None
        a["continuity_min"] = min((r["continuity"] for r in rs if r.get("continuity") is not None), default=None)
        rows.append(a)
    if not rows:
        return
    with open(res / "system_metrics.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print("\nSistem metrikleri (pipeline, koşu ortalaması):")
    for r in rows:
        def f(k, fmt="{:.0f}"):
            return fmt.format(r[k]) if r[k] is not None else "-"
        print(f"  {r['scenario']:7s} hat ort {f('pipeline_ms_mean')} ms (p95 {f('pipeline_ms_p95')}), "
              f"uygulamaya kadar {f('e2e_ms_mean')} ms, Spark gecikmesi {f('spark_lag_ms_mean')} ms, "
              f"ham {f('raw_rps')} kayıt/sn, Spark işleme {f('spark_proc_rps')} kayıt/sn, "
              f"süreklilik {f('continuity', '{:.3f}')} (min {f('continuity_min', '{:.3f}')}), komut {f('commands', '{:.1f}')}")


# Yüzde iyileşme yönü: küçük olması iyi olan metriklerde (fixed - adaptive) / fixed,
# büyük olması iyi olanlarda (adaptive - fixed) / fixed. Pozitif değer = adaptif daha iyi.
LOWER_BETTER = ["wait_s", "travel_s", "time_loss_s", "stops", "queue_mean", "queue_peak"]
HIGHER_BETTER = ["speed_kmh", "throughput_vph"]


def write_improvement(agg, res):
    by = {(a["scenario"], a["mode"]): a for a in agg}
    rows = []
    for (sc, mode), a in by.items():
        f = by.get((sc, "fixed"))
        if mode == "fixed" or not f:
            continue
        row = {"scenario": sc, "mode": mode}
        for m in LOWER_BETTER:
            row[m] = round(100 * (f[m] - a[m]) / f[m], 1) if f[m] else 0.0
        for m in HIGHER_BETTER:
            row[m] = round(100 * (a[m] - f[m]) / f[m], 1) if f[m] else 0.0
        rows.append(row)
    if not rows:
        return
    with open(res / "improvement.csv", "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    print("\nAdaptif kontrolün sabit zamanlıya göre iyileşmesi (%, pozitif = daha iyi):")
    print(f"{'senaryo':8s} {'mod':8s} " + " ".join(f"{m:>14s}" for m in LOWER_BETTER + HIGHER_BETTER))
    for r in rows:
        print(f"{r['scenario']:8s} {r['mode']:8s} " + " ".join(f"{r[m]:14.1f}" for m in LOWER_BETTER + HIGHER_BETTER))


if __name__ == "__main__":
    main()
