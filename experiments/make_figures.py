"""Deney sonuçlarından grafik ve tabloları üretir (önce experiments/summarize.py).

    python experiments/make_figures.py

Çıktılar (results/):
    figures/metrics.png          senaryo x mod metrik karşılaştırması (seed ortalaması ± std)
    figures/improvement.png      adaptif kontrolün sabit zamanlıya göre yüzde iyileşmesi
    figures/timeseries_<sc>.png  kavşak kuyruklarının zaman serisi (seed 1), adaptif plan dönemleri gölgeli
    figures/latency.png          komut başına uçtan uca gecikme dağılımı (pipeline)
    tables.md                    rapora girecek tablolar
"""
import csv
import statistics
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import config  # noqa: E402

MODE_LABEL = {"fixed": "Sabit zamanlı", "pipeline": "Adaptif (Kafka hattı)", "adaptive": "Adaptif (prototip)"}
MODE_COLOR = {"fixed": "#8e8e8e", "pipeline": "#1f77b4", "adaptive": "#9ecae1"}
SC_LABEL = {"normal": "Normal", "surge": "Ana yolda ani artış", "side": "Yan yoldan yüksek katılım"}
METRIC_LABEL = {
    "wait_s": "Ort. bekleme (sn)", "travel_s": "Ort. seyahat süresi (sn)", "time_loss_s": "Ort. zaman kaybı (sn)",
    "stops": "Araç başına duruş", "speed_kmh": "Ort. hız (km/s)", "throughput_vph": "Throughput (araç/saat)",
    "queue_mean": "Ort. kuyruk (araç)", "queue_peak": "Yoğun dönem kuyruğu (araç)",
}
PLOT_METRICS = ["wait_s", "travel_s", "stops", "speed_kmh", "queue_peak", "throughput_vph"]
IMPROVE_METRICS = ["wait_s", "travel_s", "time_loss_s", "stops", "queue_mean", "queue_peak", "speed_kmh", "throughput_vph"]


def read_csv(path):
    with open(path, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def modes_present(agg):
    return [m for m in ("fixed", "pipeline", "adaptive") if any(a["mode"] == m for a in agg)]


def fig_metrics(agg, scenarios, out):
    modes = modes_present(agg)
    by = {(a["scenario"], a["mode"]): a for a in agg}
    fig, axes = plt.subplots(2, 3, figsize=(14, 7.5))
    width = 0.8 / len(modes)
    for ax, m in zip(axes.flat, PLOT_METRICS):
        for i, mode in enumerate(modes):
            xs, ys, es = [], [], []
            for j, sc in enumerate(scenarios):
                a = by.get((sc, mode))
                if a:
                    xs.append(j + (i - (len(modes) - 1) / 2) * width)
                    ys.append(num(a[m]))
                    es.append(num(a[m + "_std"]) or 0)
            ax.bar(xs, ys, width, yerr=es, capsize=3, color=MODE_COLOR[mode], label=MODE_LABEL[mode])
        ax.set_xticks(range(len(scenarios)), [SC_LABEL.get(s, s) for s in scenarios], fontsize=8)
        ax.set_title(METRIC_LABEL[m], fontsize=10)
        ax.grid(axis="y", alpha=0.3)
    axes.flat[0].legend(fontsize=8)
    fig.suptitle("Sabit zamanlı ve adaptif kontrol: 3 seed ortalaması (hata çubuğu = std)", fontsize=12)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)


def fig_improvement(imp, scenarios, out):
    main_mode = "pipeline" if any(r["mode"] == "pipeline" for r in imp) else "adaptive"
    rows = {r["scenario"]: r for r in imp if r["mode"] == main_mode}
    fig, ax = plt.subplots(figsize=(12, 4.8))
    width = 0.8 / len(scenarios)
    colors = {"normal": "#bdbdbd", "surge": "#1f77b4", "side": "#ff7f0e"}
    for i, sc in enumerate(scenarios):
        r = rows.get(sc)
        if not r:
            continue
        xs = [k + (i - (len(scenarios) - 1) / 2) * width for k in range(len(IMPROVE_METRICS))]
        vals = [num(r[m]) for m in IMPROVE_METRICS]
        bars = ax.bar(xs, vals, width, label=SC_LABEL.get(sc, sc), color=colors.get(sc))
        for b, v in zip(bars, vals):
            if abs(v) >= 0.5:
                ax.annotate(f"{v:.0f}", (b.get_x() + b.get_width() / 2, v), ha="center",
                            va="bottom" if v >= 0 else "top", fontsize=7)
    ax.axhline(0, color="black", lw=0.8)
    ax.set_xticks(range(len(IMPROVE_METRICS)), [METRIC_LABEL[m] for m in IMPROVE_METRICS], fontsize=8, rotation=15)
    ax.set_ylabel("İyileşme (%)  pozitif = adaptif daha iyi")
    ax.set_title(f"{MODE_LABEL[main_mode]} kontrolün sabit zamanlıya göre iyileşmesi")
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)


def fig_timeseries(runs_dir, sc, adaptive_mode, cfg, out):
    group = "side" if sc == "side" else "main"
    fixed_f = runs_dir / f"{sc}_fixed_1" / "indicators.csv"
    adapt_f = runs_dir / f"{sc}_{adaptive_mode}_1" / "indicators.csv"
    if not (fixed_f.exists() and adapt_f.exists()):
        return False
    fx, ad = read_csv(fixed_f), read_csv(adapt_f)
    if not fx or not ad:
        return False
    tls = config.as_list(cfg["TLS_NAMES"])
    q_high, q_low = float(cfg["CTRL_Q_HIGH"]), float(cfg["CTRL_Q_LOW"])
    fig, axes = plt.subplots(len(tls), 1, figsize=(12, 2.6 * len(tls)), sharex=True)
    for ax, t in zip(axes, tls):
        for rows, mode in ((fx, "fixed"), (ad, adaptive_mode)):
            pts = [(int(r["time"]), float(r["queue_per_lane"])) for r in rows if r["tls"] == t and r["group"] == group]
            ax.plot([p[0] for p in pts], [p[1] for p in pts], color=MODE_COLOR[mode], lw=1.6, label=MODE_LABEL[mode])
        # adaptif koşuda sabit plan dışındaki dönemler
        plan = [(int(r["time"]), r["program"]) for r in ad if r["tls"] == t and r["group"] == group]
        for (t0, p), (t1, _) in zip(plan, plan[1:] + [(plan[-1][0] + 30, None)]):
            if p != cfg["FIXED_PROGRAM"]:
                ax.axvspan(t0, t1, color="#1f77b4" if p == "main_long" else "#ff7f0e", alpha=0.12, lw=0)
        ax.axhline(q_high, color="red", ls="--", lw=0.8)
        ax.axhline(q_low, color="green", ls="--", lw=0.8)
        ax.axvspan(float(cfg["PEAK_BEGIN"]), float(cfg["PEAK_END"]), ymin=0, ymax=0.03, color="black", alpha=0.5)
        ax.set_ylabel(f"{t} {'yan' if group == 'side' else 'ana'} yol\nkuyruk/şerit", fontsize=9)
        ax.grid(alpha=0.3)
    axes[0].legend(fontsize=8, loc="upper right")
    axes[-1].set_xlabel("Simülasyon zamanı (sn)\n"
                        "kesikli: yüksek (kırmızı) / düşük (yeşil) eşik;  gölge: adaptif uzun plan "
                        "(mavi main_long, turuncu side_long);  alttaki siyah şerit: yoğun dönem", fontsize=9)
    fig.suptitle(f"{SC_LABEL.get(sc, sc)} senaryosu, seed 1: 90 sn pencerelik kuyruk göstergesi", fontsize=11)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)
    return True


def fig_latency(runs_dir, scenarios, step_ms, out):
    data, labels = [], []
    for sc in scenarios:
        vals = []
        for f in sorted(runs_dir.glob(f"{sc}_pipeline_*/control_log.csv")):
            for r in read_csv(f):
                if r.get("event") == "decided" and r.get("received_at"):
                    vals.append((float(r["received_at"]) - float(r["source_produced_at"])) * 1000)
        if vals:
            data.append(vals)
            labels.append(f"{SC_LABEL.get(sc, sc)}\n(n={len(vals)})")
    if not data:
        return False
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.boxplot(data, tick_labels=labels, showmeans=True)
    ax.set_ylabel("Gecikme (ms, gerçek zaman)")
    ax.set_xlabel(f"Ölçüm çözünürlüğü ~{step_ms:.0f} ms: SUMO komutları her simülasyon adımında bir kez okur", fontsize=8)
    ax.set_title("Komut başına uçtan uca hat gecikmesi\n(ham kaydın SUMO'da üretilmesi -> komutun SUMO'ya ulaşması)")
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)
    return True


def md_table(header, rows):
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    lines += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(lines)


def tables_md(agg, imp, system, calib, scenarios, out):
    parts = ["# Deney sonuçları\n",
             "Bu dosya `experiments/make_figures.py` tarafından üretilir; elle düzenlemeyin.\n",
             "## 1. Trafik metrikleri (3 seed ortalaması ± standart sapma)\n"]
    hdr = ["Senaryo", "Mod", "Bekleme (sn)", "Seyahat (sn)", "Zaman kaybı (sn)", "Duruş/araç", "Hız (km/s)",
           "Throughput (araç/sa)", "Ort. kuyruk", "Yoğun dön. kuyruk", "Plan değişikliği", "Teleport"]
    order = {m: i for i, m in enumerate(("fixed", "pipeline", "adaptive"))}
    rows = []
    for a in sorted(agg, key=lambda a: (scenarios.index(a["scenario"]), order.get(a["mode"], 9))):
        def pm(m, d=1):
            return f"{num(a[m]):.{d}f} ± {num(a[m + '_std']):.{d}f}"
        rows.append([SC_LABEL.get(a["scenario"]), MODE_LABEL.get(a["mode"], a["mode"]), pm("wait_s"), pm("travel_s"),
                     pm("time_loss_s"), pm("stops", 2), pm("speed_kmh"), f"{num(a['throughput_vph']):.0f}",
                     pm("queue_mean", 2), pm("queue_peak", 2), f"{num(a['switches']):.1f}", f"{num(a['teleports']):.1f}"])
    parts.append(md_table(hdr, rows))

    parts.append("\n\n## 2. Adaptif kontrolün sabit zamanlıya göre iyileşmesi (%)\n")
    parts.append("Pozitif değer adaptif kontrolün daha iyi olduğunu gösterir. "
                 "Bekleme, seyahat, zaman kaybı, duruş ve kuyrukta azalma; hız ve throughput'ta artış.\n")
    hdr = ["Senaryo", "Mod"] + [METRIC_LABEL[m] for m in IMPROVE_METRICS]
    rows = [[SC_LABEL.get(r["scenario"]), MODE_LABEL.get(r["mode"], r["mode"])] + [f"{num(r[m]):+.1f}" for m in IMPROVE_METRICS]
            for r in sorted(imp, key=lambda r: (scenarios.index(r["scenario"]), order.get(r["mode"], 9)))]
    parts.append(md_table(hdr, rows))

    if system:
        parts.append("\n\n## 3. Sistem metrikleri (Kafka + Spark + controller hattı, senaryo başına 3 koşu ortalaması)\n")
        parts.append("Süreler gerçek zamandadır; simülasyon SIM_SPEED kat hızlı oynatılır. "
                     "SUMO komutları her simülasyon adımında bir kez okuduğundan hat gecikmesinin ölçüm "
                     "çözünürlüğü bir adımın gerçek süresidir (SIM_SPEED=10 için 100 ms). "
                     "'Uygulamaya kadar' süresi, planın güvenli geçiş için çevrim başını beklemesini de içerir. "
                     "Normal senaryoda eşik aşılmadığı için komut üretilmez; gecikme ölçülmez.\n")
        hdr = ["Senaryo", "Komut/koşu", "Hat gecikmesi ort. (ms)", "Hat p95 (ms)", "Uygulamaya kadar ort. (ms)",
               "Spark pencere gecikmesi (ms)", "Ham kayıt/sn", "Spark işleme kayıt/sn", "Süreklilik (min)"]
        rows = []
        for r in system:
            def f(k, fmt="{:.0f}"):
                v = num(r.get(k))
                return fmt.format(v) if v is not None else "-"
            rows.append([SC_LABEL.get(r["scenario"]), f("commands", "{:.1f}"), f("pipeline_ms_mean"), f("pipeline_ms_p95"),
                         f("e2e_ms_mean"), f("spark_lag_ms_mean"), f("raw_rps"), f("spark_proc_rps"),
                         f"{f('continuity', '{:.3f}')} ({f('continuity_min', '{:.3f}')})"])
        parts.append(md_table(hdr, rows))
    if calib:
        parts.append("\n\n## 4. Eşik kalibrasyonu (sabit zamanlı koşular, şerit başına kuyruk)\n")
        parts.append("Her kavşak ve grup için 90 sn pencere göstergesinin dağılımı, 3 seed birlikte. "
                     "Yoğun dönem: PEAK_BEGIN-PEAK_END. CTRL_Q_HIGH ve CTRL_Q_LOW bu tablodan seçildi.\n")
        parts.append(md_table(["Senaryo", "Kavşak", "Grup", "Tüm süre p99", "Tüm süre en yüksek",
                               "Yoğun dönem medyan", "Yoğun dönem p90"], calib))
    out.write_text("\n".join(parts) + "\n", encoding="utf-8")


def quantile(vals, q):
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(q * len(vals)))]


def calibration(runs_dir, scenarios, cfg):
    """Sabit zamanlı koşularda şerit başına kuyruk dağılımı (eşik seçiminin dayanağı)."""
    peak = (float(cfg["PEAK_BEGIN"]), float(cfg["PEAK_END"]))
    rows = []
    for sc in scenarios:
        data = {}
        for f in sorted(runs_dir.glob(f"{sc}_fixed_*/indicators.csv")):
            for r in read_csv(f):
                d = data.setdefault((r["tls"], r["group"]), ([], []))
                q = float(r["queue_per_lane"])
                d[0].append(q)
                if peak[0] <= float(r["time"]) <= peak[1]:
                    d[1].append(q)
        for (tls, g), (all_q, peak_q) in sorted(data.items()):
            rows.append([SC_LABEL.get(sc, sc), tls, "ana" if g == "main" else "yan",
                         f"{quantile(all_q, 0.99):.1f}", f"{max(all_q):.1f}",
                         f"{statistics.median(peak_q):.1f}", f"{quantile(peak_q, 0.9):.1f}"])
    return rows


def main():
    cfg = config.load()
    res = config.path(cfg, "RESULTS_DIR")
    runs_dir = res / "runs"
    figs = res / "figures"
    figs.mkdir(parents=True, exist_ok=True)
    scenarios = config.as_list(cfg["SCENARIOS"])

    agg = read_csv(res / "summary_scenarios.csv")
    imp = read_csv(res / "improvement.csv")
    system = read_csv(res / "system_metrics.csv") if (res / "system_metrics.csv").exists() else []
    adaptive_mode = "pipeline" if any(a["mode"] == "pipeline" for a in agg) else "adaptive"

    fig_metrics(agg, scenarios, figs / "metrics.png")
    fig_improvement(imp, scenarios, figs / "improvement.png")
    made = ["metrics.png", "improvement.png"]
    for sc in scenarios:
        if fig_timeseries(runs_dir, sc, adaptive_mode, cfg, figs / f"timeseries_{sc}.png"):
            made.append(f"timeseries_{sc}.png")
    step_ms = 1000.0 / float(cfg["SIM_SPEED"])
    if fig_latency(runs_dir, scenarios, step_ms, figs / "latency.png"):
        made.append("latency.png")
    tables_md(agg, imp, system, calibration(runs_dir, scenarios, cfg), scenarios, res / "tables.md")
    print("Yazıldı:", ", ".join(f"figures/{m}" for m in made), "+ tables.md ->", res)


if __name__ == "__main__":
    main()
