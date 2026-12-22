"""Spark Structured Streaming: ham kavşak ölçümlerinden pencereli göstergeler.

Girdi : TOPIC_RAW (producer; kavşak x grup x simülasyon saniyesi başına bir kayıt)
Çıktı : TOPIC_INDICATORS ve ClickHouse traffic.indicators (kavşak x pencere başına bir satır)

Pencere: olay zamanına göre WINDOW_SEC uzunlukta, SLIDE_SEC kayan pencere; SPARK_WATERMARK_SEC
gecikmeden sonra pencere kapanır ve bir kez yayımlanır (append modu).
Göstergeler ana yol (main) ve yan yol (side) için ayrı: kuyruk, şerit başına kuyruk, ortalama bekleme,
ortalama hız, doluluk ve düşük/orta/yüksek seviye etiketi.

Bu iş KONTROL KARARI VERMEZ; yalnız analiz yapar. Karar controller servisindedir.
"""
import json
import sys
import threading
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType)

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from common import config  # noqa: E402
from common.clickhouse import ClickHouse, dt64  # noqa: E402

cfg = config.load()
WINDOW, SLIDE = int(cfg["WINDOW_SEC"]), int(cfg["SLIDE_SEC"])
Q_HIGH, Q_LOW = float(cfg["CTRL_Q_HIGH"]), float(cfg["CTRL_Q_LOW"])
W_HIGH, W_LOW = float(cfg["CTRL_W_HIGH"]), float(cfg["CTRL_W_LOW"])
CHECKPOINT = cfg.get("SPARK_CHECKPOINT", "/checkpoints/indicators")
READY_FILE = Path("/tmp/spark-ready")

RAW_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("tls", StringType()),
    StructField("group", StringType()), StructField("program", StringType()),
    StructField("sim_time", DoubleType()), StructField("event_time", DoubleType()),
    StructField("produced_at", DoubleType()),
    StructField("queue", DoubleType()), StructField("waiting_sum", DoubleType()),
    StructField("vehicles", DoubleType()), StructField("speed_sum", DoubleType()),
    StructField("occupancy", DoubleType()), StructField("stopline_lanes", IntegerType()),
])


def level_expr(qpl, wait):
    """controller/logic.py level() ile aynı kural, Spark ifadesi olarak."""
    return (F.when((qpl >= Q_HIGH) | (wait >= W_HIGH), "high")
             .when((qpl < Q_LOW) & (wait < W_LOW), "low")
             .otherwise("medium"))


def group_aggs(g):
    """Bir grup (main/side) için koşullu toplamlar; pivot yerine (streaming'de daha öngörülebilir)."""
    is_g = F.col("group") == g
    veh = F.sum(F.when(is_g, F.col("vehicles")))
    n = F.sum(F.when(is_g, 1))
    return [
        (F.sum(F.when(is_g, F.col("queue"))) / n).alias(f"{g}_queue"),
        F.max(F.when(is_g, F.col("stopline_lanes"))).alias(f"{g}_lanes"),
        F.coalesce(F.sum(F.when(is_g, F.col("waiting_sum"))) / veh, F.lit(0.0)).alias(f"{g}_wait"),
        F.coalesce(F.sum(F.when(is_g, F.col("speed_sum"))) / veh, F.lit(0.0)).alias(f"{g}_speed"),
        (F.sum(F.when(is_g, F.col("occupancy"))) / n).alias(f"{g}_occupancy"),
    ]


def build_stream(spark):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", cfg["KAFKA_BOOTSTRAP"])
           .option("subscribe", cfg["TOPIC_RAW"])
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load()
           .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("r"))
           .select("r.*")
           .withColumn("ts", F.col("event_time").cast("timestamp")))

    agg = (raw.withWatermark("ts", f"{cfg['SPARK_WATERMARK_SEC']} seconds")
              .groupBy("run_id", "tls", F.window("ts", f"{WINDOW} seconds", f"{SLIDE} seconds"))
              .agg(F.count("*").alias("samples"),
                   # koşunun sanal saat başlangıcı (event_time = base + sim_time; koşu içinde sabit)
                   F.max(F.col("event_time") - F.col("sim_time")).alias("base"),
                   F.max("produced_at").alias("last_produced_at"),
                   F.max_by("program", "sim_time").alias("program"),
                   *group_aggs("main"), *group_aggs("side")))

    out = agg
    for g in ("main", "side"):
        out = out.withColumn(f"{g}_qpl", F.col(f"{g}_queue") / F.greatest(F.col(f"{g}_lanes"), F.lit(1)))
        out = out.withColumn(f"{g}_level", level_expr(F.col(f"{g}_qpl"), F.col(f"{g}_wait")))
    # Pencerenin simülasyon saatindeki sınırları
    return out.select(
        "run_id", "tls", "samples", "program", "last_produced_at",
        (F.col("window.start").cast("double") - F.col("base")).alias("window_start_sim"),
        (F.col("window.end").cast("double") - F.col("base")).alias("window_end_sim"),
        *[F.col(f"{g}_{m}") for g in ("main", "side")
          for m in ("queue", "qpl", "wait", "speed", "occupancy", "level")],
    )


def make_batch_writer(ch, written):
    def write(batch_df, batch_id):
        rows = [r.asDict() for r in batch_df.orderBy("window_end_sim").collect()]
        emitted = time.time()
        # Koşu başlamadan önce açılmış (kısmi) pencereleri at; prototip de ilk kararı t=WINDOW'da verir
        rows = [r for r in rows if r["window_start_sim"] >= -0.5]
        written[batch_id] = len(rows)
        msgs = []
        for r in rows:
            r["spark_emitted_at"] = emitted
            msgs.append((r["tls"], json.dumps(r)))
        if msgs:
            (batch_df.sparkSession.createDataFrame(msgs, "key string, value string")
                .write.format("kafka")
                .option("kafka.bootstrap.servers", cfg["KAFKA_BOOTSTRAP"])
                .option("topic", cfg["TOPIC_INDICATORS"])
                .save())
            ch.insert("indicators", [{
                **{k: r[k] for k in r if k not in ("last_produced_at", "spark_emitted_at")},
                "last_produced_at": dt64(r["last_produced_at"]), "emitted_at": dt64(emitted),
            } for r in rows])
    return write


def progress_logger(query, ch, written):
    """Mikro-batch ilerlemesini (kayıt/saniye) ClickHouse'a yazar."""
    seen = set()
    while query.isActive:
        time.sleep(5)
        for p in query.recentProgress:
            if p["batchId"] in seen:
                continue
            seen.add(p["batchId"])
            ch.insert("spark_progress", [{
                "at": dt64(time.time()), "batch_id": p["batchId"],
                "input_rows": p.get("numInputRows", 0),
                "input_rows_per_sec": p.get("inputRowsPerSecond") or 0.0,
                "processed_rows_per_sec": p.get("processedRowsPerSecond") or 0.0,
                "batch_duration_ms": p.get("durationMs", {}).get("triggerExecution", 0),
                "output_rows": written.get(p["batchId"], 0),
            }])


def main():
    ch = ClickHouse(cfg)
    ch.wait_ready()
    spark = (SparkSession.builder.appName("traffic-indicators")
             .config("spark.sql.shuffle.partitions", "3")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    written = {}   # batch_id -> yayımlanan pencere sayısı
    query = (build_stream(spark).writeStream
             .outputMode("append")
             .foreachBatch(make_batch_writer(ch, written))
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=f"{cfg['SPARK_TRIGGER_SEC']} seconds")
             .start())
    READY_FILE.write_text("ok")
    print(f"Spark akışı başladı: {cfg['TOPIC_RAW']} -> {cfg['TOPIC_INDICATORS']} + ClickHouse", flush=True)
    threading.Thread(target=progress_logger, args=(query, ch, written), daemon=True).start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
