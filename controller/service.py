"""Controller servisi: Spark göstergelerinden kontrol komutu üretir.

TOPIC_INDICATORS  ->  controller/logic.py (eşik, N ardışık pencere, hysteresis, minimum aralık)
                  ->  TOPIC_COMMANDS  (SUMO servisi çevrim başında uygular)
                  ->  ClickHouse traffic.control_decisions

Analiz (Spark) ile kontrol (bu servis) ayrı süreçlerdir; Spark karar vermez.
Her koşu (run_id) ve her kavşak için ayrı bir JunctionController durumu tutulur.
"""
import json
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import config  # noqa: E402
from common.clickhouse import ClickHouse, dt64  # noqa: E402
from controller.logic import JunctionController, Thresholds  # noqa: E402
from common.kafka import wait_for_kafka  # noqa: E402


def group(r, g):
    return {"queue_per_lane": r[f"{g}_qpl"], "wait_mean": r[f"{g}_wait"], "level": r[f"{g}_level"]}


def main():
    cfg = config.load()
    th = Thresholds.from_cfg(cfg)
    wait_for_kafka(cfg["KAFKA_BOOTSTRAP"], [cfg["TOPIC_INDICATORS"], cfg["TOPIC_COMMANDS"]])
    ch = ClickHouse(cfg)
    ch.wait_ready()

    consumer = Consumer({"bootstrap.servers": cfg["KAFKA_BOOTSTRAP"], "group.id": "controller",
                         "auto.offset.reset": "earliest", "enable.auto.commit": True})
    consumer.subscribe([cfg["TOPIC_INDICATORS"]])
    producer = Producer({"bootstrap.servers": cfg["KAFKA_BOOTSTRAP"], "linger.ms": 0})
    ctrls = {}   # (run_id, tls) -> JunctionController
    print(f"controller hazır: {cfg['TOPIC_INDICATORS']} -> {cfg['TOPIC_COMMANDS']}  eşikler={th}", flush=True)

    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        r = json.loads(msg.value())
        key = (r["run_id"], r["tls"])
        ctrl = ctrls.setdefault(key, JunctionController(r["tls"], th))
        _, decision = ctrl.update(r["window_end_sim"], group(r, "main"), group(r, "side"))
        if not decision:
            continue
        now = time.time()
        cmd = {**decision, "run_id": r["run_id"],
               "source_produced_at": r["last_produced_at"], "spark_emitted_at": r["spark_emitted_at"],
               "decided_at": now}
        producer.produce(cfg["TOPIC_COMMANDS"], key=r["tls"], value=json.dumps(cmd))
        producer.flush(5)
        ch.insert("control_decisions", [{
            "run_id": r["run_id"], "tls": r["tls"], "sim_time": decision["time"],
            "from_plan": decision["from"], "to_plan": decision["to"],
            "level_main": decision["level_main"], "level_side": decision["level_side"],
            "qpl_main": decision["qpl_main"], "qpl_side": decision["qpl_side"],
            "wait_main": decision["wait_main"], "wait_side": decision["wait_side"],
            "source_produced_at": dt64(r["last_produced_at"]),
            "spark_emitted_at": dt64(r["spark_emitted_at"]), "decided_at": dt64(now),
        }])
        print(f"[{r['run_id']}] t={decision['time']:.0f} {r['tls']}: {decision['from']} -> {decision['to']} "
              f"(ana={decision['level_main']} {decision['qpl_main']}, yan={decision['level_side']} {decision['qpl_side']})",
              flush=True)


if __name__ == "__main__":
    main()
