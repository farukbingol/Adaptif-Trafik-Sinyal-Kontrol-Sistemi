# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

İzmit'te Gazi Mustafa Kemal Bulvarı üzerindeki **üç bağlantılı sinyalize kavşağın** SUMO simülasyonundan gelen veri
Kafka üzerinden akar ve Spark Structured Streaming ile pencere bazında işlenir. Ayrı bir karar servisi
eşik kurallarıyla sinyal planını seçer, seçilen plan SUMO'ya geri uygulanır. Kontrol makine öğrenmesi kullanmaz, yalnız eşiklere dayanır.
Sonuçlar ClickHouse'ta saklanır ve Grafana'da canlı izlenir.

Akademik rapor: [docs/rapor.pdf](docs/rapor.pdf) (kaynak: [docs/rapor.md](docs/rapor.md))

## Mimari

```mermaid
flowchart LR
    OSM[(OpenStreetMap<br/>İzmit yol ağı)] -.->|netconvert| SUMO
    subgraph P[sumo servisi]
        SUMO[SUMO simülasyonu] <-->|TraCI| PR[Python üretici<br/>producer/]
    end
    PR -->|traffic-raw<br/>ham ölçüm, 1 sn| K1[(Kafka)]
    K1 --> SP[Spark Structured Streaming<br/>90 sn pencere / 30 sn kayma]
    SP -->|traffic-indicators<br/>kuyruk, bekleme, hız, doluluk, seviye| K2[(Kafka)]
    K2 --> CT[Karar servisi<br/>controller/: eşik + hysteresis]
    CT -->|control-commands<br/>plan değişikliği| K3[(Kafka)]
    K3 -->|çevrim başında uygula| PR
    SP --> CH[(ClickHouse)]
    CT --> CH
    PR --> CH
    CH --> GF[Grafana paneli]
```

Analiz katmanı (Spark) ile kontrol katmanı (controller) birbirinden ayrıdır. Spark yalnızca gösterge üretir. Planı
karar servisi seçer, SUMO tarafı da güvenli olması için yalnız çevrim başında uygular.

| Servis | Görev | Kod |
|---|---|---|
| `kafka`, `kafka-init` | Mesaj kuyruğu (KRaft). Topic'ler config'deki adlarla açıkça oluşturulur | `docker-compose.yml` |
| `sumo` | SUMO + TraCI. Ham ölçümü yayımlar, gelen komutu uygular, gecikmeyi kaydeder | `producer/`, `experiments/run_sim.py`, `common/` |
| `spark` | Kayan pencerede kavşak göstergeleri ve düşük/orta/yüksek seviyesi | `spark/indicators_job.py` |
| `controller` | Eşik kuralları, ardışık pencere şartı, hysteresis, minimum kontrol aralığı | `controller/` |
| `clickhouse` | Göstergeler, kararlar, uygulamalar, gecikme, Spark ilerlemesi | `clickhouse/init/01_schema.sql` |
| `grafana` | Canlı panel (3 kavşak, plan, kuyruk/bekleme, kontrol zaman çizelgesi, gecikme) | `grafana/` |

## Gereksinimler

- Docker ve Docker Compose v2. Yaklaşık 4 GB boş bellek yeterlidir.
- Deney script'leri için ayrıca (yalnızca [Deneyleri tekrarlama](#deneyleri-tekrarlama) bölümü): Python 3.10+, SUMO 1.29.

## Hızlı başlangıç: tek komut

```bash
docker compose up --build
```

- İlk açılışta imajlar derlenir (birkaç dakika). Ardından `sumo` servisi `config/experiment.env` içindeki senaryoyu
  oynatır: varsayılan `RUN_SCENARIO=surge`, `RUN_SEED=1`. Simülasyon 10 kat hızlı çalışır, koşu yaklaşık 6.5 dakika sürer.
- **Grafana:** <http://localhost:3000> (anonim görüntüleme açık; yönetici `admin` / `admin`). Panel otomatik açılır.
  Üstteki `run_id` listesinden koşu seçilebilir.
- Koşu bitince `sumo` servisi çıkar. Diğer servisler açık kalır. Sonuç dosyaları `results/runs/<senaryo>_pipeline_<seed>/` altına yazılır.
- Başka bir senaryo oynatmak için:
  ```bash
  RUN_SCENARIO=side RUN_SEED=2 docker compose up sumo
  ```
- Kapatmak için `docker compose down`. Veritabanını da silmek için `docker compose down -v`.

> Linux'ta kullanıcı kimliği 1000 değilse `results/` klasörüne yazabilmek için:
> `HOST_UID=$(id -u) HOST_GID=$(id -g) docker compose up --build`

## Yapılandırma

Tüm parametreler tek dosyadadır: [`config/experiment.env`](config/experiment.env). Kodda gömülü parametre yoktur.
Aynı adlı bir ortam değişkeni, dosyadaki değerin yerine geçer.

| Grup | Parametreler |
|---|---|
| Ağ | `SUMO_NET`, `TLS_IDS`, `TLS_NAMES`, `TLS_MAIN_PHASE`, `TLS_SIDE_PHASE`, `TLS_PROGRAMS` |
| Deney | `SCENARIOS`, `SEEDS`, `DEMAND_END`, `PEAK_BEGIN`, `PEAK_END` |
| Göstergeler | `WINDOW_SEC=90`, `SLIDE_SEC=30`, `QUEUE_RANGE_M=150` |
| Kontrol | `CTRL_Q_HIGH=4.0`, `CTRL_Q_LOW=1.0`, `CTRL_W_HIGH=30`, `CTRL_W_LOW=15`, `CTRL_N_CONSEC=3`, `CTRL_MIN_INTERVAL_SEC=180` |
| Akış hattı | `KAFKA_BOOTSTRAP`, `TOPIC_RAW`, `TOPIC_INDICATORS`, `TOPIC_COMMANDS`, `CLICKHOUSE_*`, `SIM_SPEED`, `SPARK_*` |

**Başka bir ağda kullanmak için** şu üç şey değiştirilir, kodda değişiklik gerekmez:
- `SUMO_NET` ve `TLS_IDS`,
- her kavşağın ana/yan faz indeksleri,
- `sumo/tls.add.xml` içindeki `fixed` / `main_long` / `side_long` planları.

## Deneyleri tekrarlama

Deney 3 senaryo × 2 kontrol modu × 3 seed = 18 koşudan oluşur:
- **Senaryolar:** normal, ana yolda ani artış, yan yoldan yüksek katılım.
- **Kontrol modları:** sabit zamanlı ve adaptif.

Hepsini tek komutla çalıştırmak için:

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
PYTHON=.venv/bin/python ./experiments/run_experiments.sh
```

| Adım | Script | Süre |
|---|---|---|
| Rota dosyaları (senaryo × seed, deterministik) | `experiments/gen_routes.sh` | ~5 sn |
| Sabit zamanlı 9 koşu (paralel) | `experiments/run_all.py --mode fixed` | ~15 sn |
| Adaptif 9 koşu, Kafka + Spark + controller hattından | `experiments/run_pipeline.py` | ~1 saat |
| Özet tablolar | `experiments/summarize.py` | saniyeler |
| Grafikler ve `results/tables.md` | `experiments/make_figures.py` | saniyeler |

Aynı senaryo ve seed için iki mod **aynı rota dosyasını** kullanır, böylece karşılaştırma adil olur.

## Sonuçlar (3 seed ortalaması)

| Senaryo | Sabit zamanlı bekleme | Adaptif bekleme | Bekleme | Seyahat süresi | Duruş | Yoğun dönem kuyruğu |
|---|---|---|---|---|---|---|
| Normal | 22.7 sn | 22.7 sn | %0 | %0 | %0 | %0 |
| Ana yolda ani artış | 72.2 sn | 34.3 sn | **−%52.5** | −%20.8 | −%32.2 | −%32.0 |
| Yan yoldan yüksek katılım | 36.7 sn | 28.2 sn | **−%23.0** | −%6.5 | −%12.1 | −%23.8 |

Normal senaryoda eşik hiç aşılmadı, plan değişmedi. Hat ortalama ~2.7 sn gecikmeyle çalıştı ve hiç pencere kaybetmedi
(süreklilik 1.000). Tüm tablolar [results/tables.md](results/tables.md) dosyasında, grafikler [results/figures/](results/figures/) klasöründe.

![Metrik karşılaştırması](results/figures/metrics.png)

**Grafana paneli** (ani artış senaryosu, tohum 1):

![Grafana paneli](docs/grafana.png)

## Klasör yapısı

```
config/experiment.env    tüm parametreler
docker-compose.yml       servisler
common/                  ortak modüller (config, ağ, göstergeler, ClickHouse, Kafka)
producer/                SUMO-Kafka köprüsü ve SUMO imajı
spark/                   Spark Structured Streaming işi
controller/              eşik tabanlı karar servisi
clickhouse/init/         veritabanı şeması
grafana/                 veri kaynağı, panel ve paneli üreten script
sumo/                    OSM ağı, sinyal planları, senaryo akışları, rota dosyaları
experiments/             koşu, özet ve grafik script'leri
results/                 özet CSV'ler, tablolar, grafikler (koşu ham çıktıları git dışında)
docs/                    akademik rapor
```

## Veri kaynakları ve üçüncü taraf yazılımlar

| Bileşen | Sürüm | Lisans / not |
|---|---|---|
| OpenStreetMap haritası | Aralık 2026 (osmWebWizard) | © OpenStreetMap katkıcıları, ODbL |
| Eclipse SUMO, TraCI, sumolib | 1.29 | EPL-2.0 |
| Apache Kafka | 3.9.1 | Apache-2.0 |
| Apache Spark (Structured Streaming, spark-sql-kafka) | 3.5.3 | Apache-2.0 |
| ClickHouse | 24.8 | Apache-2.0 |
| Grafana, grafana-clickhouse-datasource | 11.3.0 | AGPL-3.0 / Apache-2.0 |
| confluent-kafka (Python) | 2.6.1 | Apache-2.0 |
| matplotlib | 3.x | PSF tabanlı |

Trafik talebi sentetiktir: SUMO `randomTrips` ile arka plan trafiği, tanımlı akışlar ve `duarouter` ile üretilir. Gerçek sayım verisi kullanılmamıştır.
