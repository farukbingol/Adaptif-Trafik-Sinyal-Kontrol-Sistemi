"""grafana/dashboards/traffic.json dosyasını üretir:  python grafana/build_dashboard.py"""
import json
from pathlib import Path

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}
TLS = ["T1", "T2", "T3"]
RUN = "run_id = '${run_id}'"


def q(sql, ref="A"):
    return {"refId": ref, "datasource": DS, "editorType": "sql", "format": 1, "queryType": "table", "rawSql": sql}


def panel(pid, title, ptype, x, y, w, h, sql, desc="", **extra):
    p = {"id": pid, "title": title, "type": ptype, "description": desc, "datasource": DS,
         "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [q(sql)]}
    p.update(extra)
    return p


def wide(metric, label):
    cols = ", ".join(f"maxIf({g}_{metric}, tls='{t}') AS \"{t} {'ana' if g == 'main' else 'yan'}\""
                     for t in TLS for g in ("main", "side"))
    return f"SELECT emitted_at AS time, {cols} FROM traffic.indicators WHERE {RUN} GROUP BY time ORDER BY time"


ts = {"fieldConfig": {"defaults": {"custom": {"lineWidth": 2, "spanNulls": True}}, "overrides": []}}
# Plan renkleri: sabit plan gri, ana yol uzun yeşil mavi, yan yol uzun yeşil turuncu
PLAN_COLORS = {"fieldConfig": {"defaults": {"color": {"mode": "thresholds"}, "mappings": [{"type": "value", "options": {
    "fixed": {"color": "#8e8e8e", "index": 0, "text": "fixed"},
    "main_long": {"color": "blue", "index": 1, "text": "main_long"},
    "side_long": {"color": "orange", "index": 2, "text": "side_long"}}}]}, "overrides": []}}
NEUTRAL = {"fieldConfig": {"defaults": {"color": {"mode": "fixed", "fixedColor": "text"}}, "overrides": []},
           "options": {"colorMode": "value", "graphMode": "none", "textMode": "value_and_name"}}
panels = [
    panel(1, "Kavşakların anlık durumu (son pencere)", "table", 0, 0, 24, 6,
          "SELECT tls AS `Kavşak`, argMax(program, window_end_sim) AS `Aktif plan`,"
          " argMax(main_level, window_end_sim) AS `Ana yol seviye`, argMax(side_level, window_end_sim) AS `Yan yol seviye`,"
          " round(argMax(main_qpl, window_end_sim), 2) AS `Ana kuyruk/şerit`, round(argMax(side_qpl, window_end_sim), 2) AS `Yan kuyruk/şerit`,"
          " round(argMax(main_wait, window_end_sim), 1) AS `Ana bekleme sn`, round(argMax(side_wait, window_end_sim), 1) AS `Yan bekleme sn`,"
          " round(argMax(main_speed, window_end_sim) * 3.6, 1) AS `Ana hız km/s`, round(argMax(side_speed, window_end_sim) * 3.6, 1) AS `Yan hız km/s`,"
          " max(window_end_sim) AS `Sim zamanı`"
          f" FROM traffic.indicators WHERE {RUN} GROUP BY tls ORDER BY tls",
          "Spark'ın en son yayımladığı 90 sn'lik pencere. Seviye: low/medium/high."),
    panel(2, "Seçili sinyal planı (zaman çizelgesi)", "state-timeline", 0, 6, 24, 5,
          "SELECT emitted_at AS time, " + ", ".join(f"anyIf(program, tls='{t}') AS {t}" for t in TLS) +
          f" FROM traffic.indicators WHERE {RUN} GROUP BY time ORDER BY time",
          "Her pencerede SUMO'da çalışan plan: fixed (gri) / main_long (mavi) / side_long (turuncu).",
          options={"showValue": "auto", "mergeValues": True, "rowHeight": 0.8,
                   "legend": {"showLegend": False}}, **PLAN_COLORS),
    panel(3, "Kuyruk uzunluğu (araç / şerit)", "timeseries", 0, 11, 12, 8, wide("qpl", "kuyruk"),
          "Yaklaşımın 150 m içindeki duran araçlar / stop çizgisindeki şerit sayısı. Eşikler: yüksek >= 4, düşük < 1.", **ts),
    panel(4, "Ortalama bekleme süresi (sn)", "timeseries", 12, 11, 12, 8, wide("wait", "bekleme"), **ts),
    panel(5, "Kontrol değişiklikleri", "table", 0, 19, 16, 8,
          "SELECT a.applied_at AS `Uygulandı`, a.tls AS `Kavşak`, d.from_plan AS `Önceki`, a.to_plan AS `Yeni plan`,"
          " d.level_main AS `Ana`, d.level_side AS `Yan`, round(d.qpl_main, 2) AS `Ana k/ş`, round(d.qpl_side, 2) AS `Yan k/ş`,"
          " a.sim_decided AS `Karar (sim sn)`, a.sim_applied AS `Uygulama (sim sn)`,"
          " round(a.pipeline_ms) AS `Hat gecikmesi ms`, round(a.e2e_ms) AS `Uçtan uca ms`"
          " FROM traffic.control_applied a LEFT JOIN traffic.control_decisions d"
          " ON a.run_id = d.run_id AND a.tls = d.tls AND a.sim_decided = d.sim_time"
          f" WHERE a.{RUN} ORDER BY a.sim_applied",
          "Karar çevrim başında uygulanır; uçtan uca gecikme bu bekleyişi de içerir."),
    panel(6, "Uçtan uca gecikme", "stat", 16, 19, 8, 8,
          "SELECT round(avg(pipeline_ms)) AS `Hat ort. ms`, round(quantile(0.95)(pipeline_ms)) AS `Hat p95 ms`,"
          " round(avg(e2e_ms)) AS `Uygulamaya kadar ort. ms`, count() AS `Komut`"
          f" FROM traffic.control_applied WHERE {RUN}",
          "Hat: ham kaydın SUMO'da üretilmesinden komutun SUMO'ya ulaşmasına. Uygulamaya kadar: çevrim başı beklemesi dahil.",
          **NEUTRAL),
    panel(7, "Spark işleme hızı (kayıt / sn)", "timeseries", 0, 27, 12, 7,
          "SELECT at AS time, processed_rows_per_sec AS `işlenen`, input_rows_per_sec AS `gelen`"
          " FROM traffic.spark_progress WHERE $__timeFilter(at) ORDER BY time", **ts),
    panel(8, "Akış sürekliliği", "stat", 12, 27, 12, 7,
          "SELECT (SELECT max(raw_records) FROM traffic.runs WHERE " + RUN + ") AS `Ham kayıt`,"
          " count() AS `Pencere`, round(max(window_end_sim)) AS `Son pencere (sim sn)`,"
          " round(max(dateDiff('millisecond', last_produced_at, emitted_at))) AS `Maks. Spark gecikmesi ms`"
          f" FROM traffic.indicators WHERE {RUN}", **NEUTRAL),
]

dashboard = {
    "uid": "trafik", "title": "Adaptif Trafik Sinyal Kontrolü", "timezone": "browser",
    "refresh": "5s", "time": {"from": "now-15m", "to": "now"}, "schemaVersion": 39,
    "templating": {"list": [{
        "name": "run_id", "label": "Koşu", "type": "query", "datasource": DS,
        "query": "SELECT run_id FROM traffic.runs WHERE status = 'started' ORDER BY at DESC",
        "refresh": 2, "current": {}, "sort": 0,
    }]},
    "panels": panels,
}
out = Path(__file__).resolve().parent / "dashboards" / "traffic.json"
out.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"yazıldı: {out}")
