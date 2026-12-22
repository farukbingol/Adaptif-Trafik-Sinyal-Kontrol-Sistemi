"""SUMO sürecinin Kafka ve ClickHouse bağlantısı (experiments/run_sim.py --mode pipeline kullanır).

  publish()        her simülasyon adımında kavşak/grup başına ham ölçümü TOPIC_RAW'a yazar
  poll_commands()  TOPIC_COMMANDS'tan bu koşuya ait kontrol komutlarını bloklamadan okur
  log_applied()    SUMO'da uygulanan komutu ve uçtan uca gecikmeyi ClickHouse'a yazar

Olay zamanı (Spark pencereleri için):
  event_time = run_start_wall * SIM_SPEED + sim_time
Gerçek saatten SIM_SPEED kat hızlı akan sanal bir saattir. Ardışık koşularda sim_time yeniden 0'dan
başlasa da olay zamanı hep ileri gider; böylece Spark'ın watermark'ı yeni koşunun kayıtlarını atmaz.
"""
import json
import time
import uuid

from confluent_kafka import Consumer, Producer

from common.clickhouse import ClickHouse, dt64
from common.kafka import wait_for_kafka


class PipelineBridge:
    def __init__(self, cfg, scenario, seed, tls_map):
        self.cfg = cfg
        self.tls_map = tls_map
        self.speed = float(cfg["SIM_SPEED"])
        self.run_id = f"{scenario}-s{seed}-{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:4]}"
        self.scenario, self.seed = scenario, seed
        self.start_wall = time.time()
        self.event_base = self.start_wall * self.speed
        self.topic_raw = cfg["TOPIC_RAW"]
        self.sent = 0

        wait_for_kafka(cfg["KAFKA_BOOTSTRAP"], [cfg["TOPIC_RAW"], cfg["TOPIC_COMMANDS"]])
        self.producer = Producer({"bootstrap.servers": cfg["KAFKA_BOOTSTRAP"],
                                  "linger.ms": 20, "compression.type": "lz4"})
        self.consumer = Consumer({"bootstrap.servers": cfg["KAFKA_BOOTSTRAP"],
                                  "group.id": f"sumo-{self.run_id}",
                                  "auto.offset.reset": "latest",
                                  "enable.auto.commit": False})
        self.consumer.subscribe([cfg["TOPIC_COMMANDS"]])
        # Atama tamamlanana kadar bekle; yoksa ilk komutlar "latest" ofsetinden önce kalabilir
        end = time.time() + 30
        while not self.consumer.assignment() and time.time() < end:
            self.consumer.poll(0.5)

        self.ch = ClickHouse(cfg)
        self.ch.wait_ready()
        self.ch.insert("runs", [self._run_row("started", 0.0)])

    # ------------------------------------------------------------------ zaman
    def pace(self, sim_time):
        """Simülasyonu SIM_SPEED hızına sabitler (hat gerçek zamanlı çalışabilsin diye)."""
        target = self.start_wall + sim_time / self.speed
        delay = target - time.time()
        if delay > 0:
            time.sleep(delay)

    # ------------------------------------------------------------------ ham veri
    def publish(self, sim_time, samples, programs):
        now = time.time()
        event_time = self.event_base + sim_time
        for (tls, group), s in samples.items():
            rec = {
                "run_id": self.run_id, "scenario": self.scenario, "seed": self.seed,
                "tls": tls, "tls_id": self.tls_map[tls], "group": group,
                "sim_time": sim_time, "event_time": event_time, "produced_at": now,
                "program": programs[tls],
                "queue": s["queue"], "waiting_sum": s["waiting_sum"], "vehicles": s["vehicles"],
                "speed_sum": s["speed_sum"], "occupancy": s["occupancy"],
                "stopline_lanes": s["stopline_lanes"],
            }
            self.producer.produce(self.topic_raw, key=tls, value=json.dumps(rec))
            self.sent += 1
        self.producer.poll(0)

    # ------------------------------------------------------------------ komutlar
    def poll_commands(self):
        cmds = []
        while True:
            msg = self.consumer.poll(0)
            if msg is None:
                break
            if msg.error():
                continue
            cmd = json.loads(msg.value())
            if cmd.get("run_id") == self.run_id:
                cmd["received_at"] = time.time()
                cmds.append(cmd)
        return cmds

    def log_applied(self, cmd, sim_applied):
        now = time.time()
        self.ch.insert("control_applied", [{
            "run_id": self.run_id, "tls": cmd["tls"], "to_plan": cmd["to"],
            "sim_decided": cmd["time"], "sim_applied": sim_applied,
            "wait_cycle_sim": sim_applied - cmd["time"],
            "source_produced_at": dt64(cmd["source_produced_at"]),
            "spark_emitted_at": dt64(cmd["spark_emitted_at"]),
            "decided_at": dt64(cmd["decided_at"]),
            "received_at": dt64(cmd["received_at"]),
            "applied_at": dt64(now),
            "pipeline_ms": (cmd["received_at"] - cmd["source_produced_at"]) * 1000,
            "e2e_ms": (now - cmd["source_produced_at"]) * 1000,
        }])
        return now

    # ------------------------------------------------------------------ kapanış
    def _run_row(self, status, sim_time):
        return {"run_id": self.run_id, "scenario": self.scenario, "seed": self.seed, "mode": "pipeline",
                "status": status, "at": dt64(time.time()), "sim_time": sim_time, "raw_records": self.sent}

    def close(self, sim_time):
        self.producer.flush(10)
        self.consumer.close()
        self.ch.insert("runs", [self._run_row("finished", sim_time)])
