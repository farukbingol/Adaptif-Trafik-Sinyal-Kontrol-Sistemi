-- Adaptif trafik sinyal kontrolü: ClickHouse şeması.
-- Konteyner ilk açılışta bu dosyayı çalıştırır (/docker-entrypoint-initdb.d).
-- Zaman sütunları UTC; sim_* sütunları simülasyon saniyesidir.

CREATE DATABASE IF NOT EXISTS traffic;

-- Her simülasyon koşusu (producer başlangıçta ve bitişte yazar)
CREATE TABLE IF NOT EXISTS traffic.runs
(
    run_id      String,
    scenario    LowCardinality(String),
    seed        UInt16,
    mode        LowCardinality(String),
    status      LowCardinality(String),   -- started / finished
    at          DateTime64(3, 'UTC'),
    sim_time    Float32,
    raw_records UInt64
)
ENGINE = MergeTree ORDER BY (run_id, at);

-- Spark'ın pencereli kavşak göstergeleri (kavşak x pencere başına bir satır, ana ve yan yol birlikte)
CREATE TABLE IF NOT EXISTS traffic.indicators
(
    run_id            String,
    tls               LowCardinality(String),
    window_start_sim  Float32,
    window_end_sim    Float32,
    samples           UInt32,
    main_queue        Float32,
    main_qpl          Float32,              -- kuyruk / stop çizgisindeki şerit sayısı
    main_wait         Float32,
    main_speed        Float32,
    main_occupancy    Float32,
    main_level        LowCardinality(String),
    side_queue        Float32,
    side_qpl          Float32,
    side_wait         Float32,
    side_speed        Float32,
    side_occupancy    Float32,
    side_level        LowCardinality(String),
    program           LowCardinality(String),   -- pencere sonunda SUMO'da çalışan plan
    last_produced_at  DateTime64(3, 'UTC'),     -- penceredeki en son ham kaydın üretim anı
    emitted_at        DateTime64(3, 'UTC')      -- Spark'ın pencereyi yayımladığı an
)
ENGINE = MergeTree ORDER BY (run_id, tls, window_end_sim);

-- Controller kararları
CREATE TABLE IF NOT EXISTS traffic.control_decisions
(
    run_id            String,
    tls               LowCardinality(String),
    sim_time          Float32,
    from_plan         LowCardinality(String),
    to_plan           LowCardinality(String),
    level_main        LowCardinality(String),
    level_side        LowCardinality(String),
    qpl_main          Float32,
    qpl_side          Float32,
    wait_main         Float32,
    wait_side         Float32,
    source_produced_at DateTime64(3, 'UTC'),
    spark_emitted_at  DateTime64(3, 'UTC'),
    decided_at        DateTime64(3, 'UTC')
)
ENGINE = MergeTree ORDER BY (run_id, tls, sim_time);

-- SUMO'da uygulanan komutlar ve uçtan uca gecikme
--   pipeline_ms = komutun producer'a ulaştığı an - kararı tetikleyen ham kaydın üretim anı
--   e2e_ms      = planın SUMO'da uygulandığı an  - aynı ham kaydın üretim anı
--                 (uygulama bilerek bir sonraki çevrim başını bekler; fark wait_cycle_sim olarak ayrıca tutulur)
CREATE TABLE IF NOT EXISTS traffic.control_applied
(
    run_id            String,
    tls               LowCardinality(String),
    to_plan           LowCardinality(String),
    sim_decided       Float32,
    sim_applied       Float32,
    wait_cycle_sim    Float32,
    source_produced_at DateTime64(3, 'UTC'),
    spark_emitted_at  DateTime64(3, 'UTC'),
    decided_at        DateTime64(3, 'UTC'),
    received_at       DateTime64(3, 'UTC'),
    applied_at        DateTime64(3, 'UTC'),
    pipeline_ms       Float64,
    e2e_ms            Float64
)
ENGINE = MergeTree ORDER BY (run_id, tls, sim_applied);

-- Spark mikro-batch ilerlemesi (işlenen kayıt/saniye, akış sürekliliği)
CREATE TABLE IF NOT EXISTS traffic.spark_progress
(
    at                      DateTime64(3, 'UTC'),
    batch_id                UInt64,
    input_rows              UInt64,
    input_rows_per_sec      Float64,
    processed_rows_per_sec  Float64,
    batch_duration_ms       UInt64,
    output_rows             UInt64
)
ENGINE = MergeTree ORDER BY at;
