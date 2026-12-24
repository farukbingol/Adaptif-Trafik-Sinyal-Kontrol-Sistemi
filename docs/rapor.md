# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

*Yazılım Geliştirme Laboratuvarı I, 2. Proje Raporu*

## Özet

Bu çalışmada İzmit'teki üç bağlantılı sinyalize kavşak üzerinde gerçek zamanlı bir adaptif sinyal kontrol sistemi kuruldu.
SUMO simülasyonundan TraCI ile okunan ölçümler Apache Kafka'ya yazılır. Apache Spark Structured Streaming bu ölçümleri
90 saniyelik kayan pencerelerde işleyip kavşak göstergelerine dönüştürür. Ayrı bir karar servisi bu göstergelere eşik
kurallarını uygular ve gerekirse önceden tanımlı bir sinyal planını seçer. Komut Kafka üzerinden SUMO'ya geri döner.
Göstergeler ve kararlar ClickHouse'ta saklanır, Grafana'da canlı izlenir. Tüm sistem tek bir Docker Compose komutuyla başlar.

Üç senaryo (normal, ana yolda ani talep artışı, yan yoldan yüksek katılım) üç farklı rastgele tohumla, sabit zamanlı ve
adaptif kontrolle çalıştırıldı (18 koşu). Adaptif kontrol ortalama bekleme süresini ani artış senaryosunda %52.5,
yan yol senaryosunda %23.0 azalttı. Normal senaryoda eşik aşılmadığı için plan hiç değiştirilmedi.
Veri hattında ölçümün üretilmesinden komutun simülasyona ulaşmasına kadar geçen ortalama gecikme yaklaşık 2.7 saniyeydi.
Hiçbir koşuda gösterge penceresi kaybolmadı.

## 1. Problem tanımı

Sabit zamanlı sinyal planları her çevrimde aynı yeşil süreleri verir. Talep kısa bir süreliğine bir yönde arttığında
bu plan buna uyum sağlayamaz: kuyruklar büyür, bekleme süresi artar. Kuyruk, bağlantılı kavşaklarda bir sonraki
kavşağa da taşar.

Bu projede şu soru ele alındı: Bağlantılı kavşaklardan gelen akış verisi yakın gerçek zamanlı olarak işlenip yoğunluk belirli eşikleri
aştığında uygun plan otomatik seçilirse, sabit zamanlı kontrole göre ne kadar iyileşme sağlanır ve bunun sistem
gecikmesi ne olur? Kontrol yalnız ölçülebilir göstergelere ve eşik kurallarına dayanır. Makine öğrenmesi ya da pekiştirmeli
öğrenme kullanılmadı.

## 2. Seçilen gerçek konum

Ağ, İzmit (Kocaeli) merkezinde **Gazi Mustafa Kemal Bulvarı** üzerindeki yaklaşık 2.7 km × 1.2 km'lik bir bölgeden
alındı (enlem 40.765–40.769, boylam 29.950–29.976). Bulvar şehir içinde doğu-batı yönündeki ana arterlerden biridir. Seçilen
üç kavşak aynı bulvar üzerindedir, birbirini doğrudan etkiler:

| Kavşak | Ana yol | Yan yol | Sabit plan |
|---|---|---|---|
| T1 | Gazi Mustafa Kemal Bulvarı | Kavaklar Caddesi | 4 faz, 90 sn çevrim |
| T2 | Gazi Mustafa Kemal Bulvarı | Adnan Menderes Bulvarı | 4 faz, 90 sn çevrim |
| T3 (Yahyakaptan Kavşağı) | Gazi Mustafa Kemal Bulvarı | Necip Fazıl Caddesi / Kandıra yolu | 6 faz, 90 sn çevrim |

Harita OpenStreetMap'ten SUMO `osmWebWizard` aracıyla indirildi ve `netconvert` ile SUMO ağına dönüştürüldü
(489 yol parçası, 225 düğüm). Gerçek trafik sayım verisi kullanılmadı. Talep, aşağıda anlatıldığı gibi kontrollü ve
tekrarlanabilir biçimde sentetik olarak üretildi.

## 3. Veri ve senaryo hazırlama

Her senaryonun talebi üç katmandan oluşur. Hepsi `experiments/gen_routes.sh` ile üretilir:

1. **Arka plan trafiği:** SUMO `randomTrips` ile ağın kenarlarından rastgele yolculuklar üretilir (ortalama 6 sn'de bir araç).
   Tohum değeri seed'e bağlıdır.
2. **Temel akışlar** (`sumo/scenarios/normal.flows.xml`): Bulvarın iki yönü ve yan yollar için saatlik sabit akışlar
   (ör. batı→doğu bulvar 450 araç/sa, Kavaklar Caddesi her iki yönden 150 araç/sa).
3. **Senaryo akışları:** yalnız 1200–2400. saniyeler arasında (yoğun dönem) eklenen ek talep.

| Senaryo | Ek talep (1200–2400 sn) | Toplam araç |
|---|---|---|
| Normal | yok | 2430 |
| Ana yolda ani artış (`surge`) | Bulvar batı→doğu +600, doğu→batı +500 araç/sa | 2797 |
| Yan yoldan yüksek katılım (`side`) | Kavaklar Cd. +800, Adnan Menderes +400, Kandıra yolu +1200 araç/sa | 3232 |

Talep 0–3600. saniyeler arasında üretilir. Simülasyon ağ boşalınca biter (en geç 5400. sn). Yollar `duarouter` ile önceden
hesaplanır. Aynı senaryo ve tohum için sabit zamanlı ve adaptif koşular **aynı rota dosyasını** kullanır. Böylece iki
yaklaşım tamamen aynı talep altında karşılaştırılır. Script tekrar çalıştırıldığında aynı rotaları üretir.

## 4. Yazılım mimarisi

```mermaid
flowchart TB
    OSM[(OpenStreetMap)] -.->|netconvert| SUMO
    subgraph P[sumo servisi]
        SUMO[SUMO simülasyonu] <-->|TraCI| PR[Python üretici]
    end
    PR -->|traffic-raw| K[(Kafka)]
    K -->|traffic-raw| SP[Spark Structured Streaming<br/>90 sn pencere, 30 sn kayma]
    SP -->|traffic-indicators| K
    K -->|traffic-indicators| CT[Karar servisi<br/>eşik + hysteresis]
    CT -->|control-commands| K
    K -->|control-commands<br/>çevrim başında uygula| PR
    SP --> CH[(ClickHouse)]
    CT --> CH
    PR -->|gecikme kaydı| CH
    CH --> GF[Grafana paneli]
```

*Şekil 1. Sistem mimarisi ve veri akışı. Kesikli ok, ağın bir kez hazırlandığını gösterir.*

Sistem Docker Compose ile başlatılan yedi servisten oluşur. Bunlar Kafka, topic oluşturucu, ClickHouse, Spark,
karar servisi, SUMO ve Grafana'dır. Tüm parametreler tek bir dosyada tutulur (`config/experiment.env`) ve servislere ortam değişkeni
olarak verilir. Bu parametreler topic adları, eşikler, pencere boyu, kavşak kimlikleri ve faz indeksleridir. Başka bir ağ için yalnız bu
dosya ve sinyal planları değiştirilir.

**Veri akışı:**

1. **SUMO + üretici.** Her simülasyon saniyesinde her kavşağın ana ve yan yol yaklaşımı için ham ölçüm okunur. Okunan değerler
   duran araç sayısı, toplam bekleme, araç sayısı, hız toplamı ve doluluktur. Ölçüm, durma çizgisinden 150 m geriye
   kadar olan şeritlerden alınır. Mesaja `produced_at` (gerçek zaman damgası) ve `event_time` eklenip `traffic-raw`
   topic'ine yazılır. Saniyede yaklaşık 60 kayıt üretilir (3 kavşak × 2 grup × 10 kat hız).
2. **Spark Structured Streaming.** `traffic-raw` akışını olay zamanına göre 90 sn'lik, 30 sn kayan pencerelerde
   gruplar (watermark 5 sn). Her kavşak ve grup için şunları hesaplar: ortalama kuyruk, **şerit başına kuyruk**, ortalama bekleme, ortalama
   hız, doluluk ve düşük/orta/yüksek seviyesi. Sonuç `traffic-indicators` topic'ine ve ClickHouse'a yazılır. Spark karar
   vermez, yalnız gösterge üretir.
3. **Karar servisi.** Göstergeleri okur, her kavşak için ayrı bir durum makinesi işletir (bölüm 5). Plan değişikliği
   gerekirse `control-commands` topic'ine komut yazar ve kararı ClickHouse'a kaydeder.
4. **SUMO tarafında uygulama.** Komut alındığında plan hemen değiştirilmez. Çevrimin ortasında plan değiştirmek sarı
   ışığı atlatabilir. Bu nedenle plan, kavşak bir sonraki çevrimin ilk fazına girerken uygulanır. Uygulama anında
   uçtan uca gecikme hesaplanıp ClickHouse'a yazılır.
5. **Grafana.** ClickHouse'tan beslenen panelde şunlar görülür: üç kavşağın anlık durumu, seçili plan zaman çizelgesi,
   kuyruk ve bekleme grafikleri, kontrol değişiklikleri tablosu, gecikme, Spark işleme hızı ve akış sürekliliği.

**ClickHouse tabloları:** `runs` (koşular), `indicators` (pencere göstergeleri), `control_decisions` (kararlar),
`control_applied` (uygulamalar ve gecikme), `spark_progress` (Spark mikro-batch istatistikleri).

![Grafana paneli](grafana.png)

*Şekil 2. Ani artış senaryosu (tohum 1) bittikten sonra Grafana paneli. Zaman çizelgesinde T2'nin, ardından T1'in
`main_long` planına geçip geri döndüğü; altta kararlar, gecikme ve akış sürekliliği görülüyor.*

## 5. Gösterge ve eşik mantığı

**Gösterge.** Ana karar göstergesi *şerit başına kuyruk*tur: grubun durma çizgisinden 150 m içindeki duran araç sayısı,
durma çizgisindeki şerit sayısına bölünür. Böylece farklı genişlikteki yaklaşımlar karşılaştırılabilir olur. Bekleme
süresi ikinci, emniyet amaçlı bir göstergedir.

**Seviyeler** (her pencere, her kavşak, ana ve yan grup için ayrı):

| Seviye | Koşul |
|---|---|
| Yüksek | şerit başına kuyruk ≥ 4.0 **veya** ortalama bekleme ≥ 30 sn |
| Düşük | şerit başına kuyruk < 1.0 **ve** ortalama bekleme < 15 sn |
| Orta | diğer durumlar |

**Eşiklerin seçimi.** Eşikler sabit zamanlı koşuların gösterge dağılımından seçildi (`results/tables.md`, tablo 4).
Normal senaryoda hiçbir kavşak grubunda şerit başına kuyruğun %99'luk değeri 2.1'i geçmedi. Tıkanan dört grupta
(ani artışta T1 ve T2 ana yol, yan yol senaryosunda T1 ve T3 yan yol) yoğun dönem medyanı 4.4 ile 5.9 arasında.
Yüksek eşik (4.0) bu iki bölgenin arasına kondu: normal trafikte aşılmaz, tıkanan grupta yoğun dönemin çoğunda aşılır. Düşük eşik (1.0) ile yüksek eşik arasındaki boşluk **hysteresis bandıdır**: uzun plana geçen
kavşak, kuyruk yalnız eşiğin biraz altına indiğinde değil, ancak gerçekten azaldığında sabit plana döner.

**Planlar** (`sumo/tls.add.xml`, hepsi 90 sn çevrim; yalnız yeşil süreleri değişir, sarı ve ara fazlar aynı kalır):

| Plan | T1 ve T2: ana / yan yol yeşili | T3: ana / yan yol yeşili |
|---|---|---|
| `fixed` (sabit zamanlı, başlangıç) | 39 / 39 sn | 35 / 34 sn |
| `main_long` | 55 / 23 sn | 45 / 24 sn |
| `side_long` | 23 / 55 sn | 25 / 44 sn |

T3'te 6 sn'lik bir ara faz (dönüşler) ve üç sarı faz olduğu için yeşil süreler daha kısadır.

**Karar kuralı** (`controller/logic.py`):

- Sabit plandayken:
  - Ana grup yüksek, yan grup yüksek değil ve ana grubun kuyruğu yan grubunkinden az değilse `main_long` istenir.
  - Simetrik koşulda `side_long` istenir.
- `main_long`'dayken, ana grup düşüğe indiğinde ya da yan grup baskın hale geldiğinde `fixed`'e dönülür.
- `side_long`'dayken, yan grup düşüğe indiğinde ya da ana grup yüksek seviyeye çıktığında `fixed`'e dönülür.
  Ana yol daha fazla aracı taşıdığı için öncelik ona verilir.
- İstenen plan **3 ardışık pencere** (30 sn kaymayla yaklaşık 90 sn) boyunca aynı kalmazsa değişiklik yapılmaz.
- İki plan değişikliği arasında en az **180 sn** geçmelidir (minimum kontrol aralığı).

Bu üç mekanizma birlikte, gürültülü ölçümler yüzünden planın sürekli gidip gelmesini engeller. Bunlar ardışık pencere şartı,
hysteresis bandı ve minimum aralıktır. Deneylerde her koşu en fazla 4 plan değişikliği yaptı: iki kavşak uzun plana geçip geri döndü.

## 6. Deneysel tasarım

- **Senaryolar:** normal, ani artış (`surge`), yan yoldan yüksek katılım (`side`).
- **Kontrol modları:**
  - sabit zamanlı (`fixed` planı tüm süre),
  - adaptif (Kafka + Spark + karar servisi hattı üzerinden).
- **Tekrar:** her senaryo × mod için 3 farklı tohum (1, 2, 3). Toplam 18 koşu. Sonuçlar tohum ortalaması ± standart sapma olarak verildi.
- **Adillik:** aynı ağ, aynı rota dosyası, aynı simülasyon süresi ve başlangıç koşulu. Adaptif koşu da `fixed` planla başlar.
- **Simülasyon hızı:** adaptif koşularda simülasyon gerçek zamanın 10 katı hızda oynatıldı (bir koşu yaklaşık 6.5 dk).
  Gecikmeler gerçek zamanda ölçüldü.
- **Kontrol deneyi:** aynı kontrol mantığı Kafka/Spark olmadan, doğrudan simülasyon içinde de çalıştırıldı (prototip).
  Bu deney, veri hattının sonuçları bozup bozmadığını görmek için yapıldı.

**Metrikler:**

| Boyut | Metrik | Kaynak |
|---|---|---|
| Trafik | Ortalama bekleme, seyahat süresi, zaman kaybı, araç başına duruş, ortalama hız | SUMO tripinfo (yolculuğunu tamamlayan araçlar) |
| Trafik | Throughput (talep süresi içinde ağdan çıkan araç/saat), kavşak kuyruğu (tüm süre ve yoğun dönem) | SUMO + TraCI |
| Sistem | Uçtan uca gecikme, Spark pencere gecikmesi, işlenen kayıt/sn, akış sürekliliği | ClickHouse |
| Karşılaştırma | Sabit zamanlıya göre yüzde iyileşme | `experiments/summarize.py` |

Akış sürekliliği şöyle hesaplandı: yayımlanan pencere sayısı / beklenen pencere sayısı. Değerin 1.0 olması, hiç pencere
kaybolmadığı anlamına gelir. Tüm tablo ve grafikler `experiments/summarize.py` ve `experiments/make_figures.py` ile koddan üretildi.

## 7. Sonuçlar

### 7.1 Trafik performansı

*Tablo 1. Trafik metrikleri, 3 tohum ortalaması ± standart sapma.*

| Senaryo | Mod | Bekleme (sn) | Seyahat (sn) | Duruş/araç | Hız (km/s) | Throughput (araç/sa) | Yoğun dönem kuyruğu (araç) | Plan değişikliği |
|---|---|---|---|---|---|---|---|---|
| Normal | Sabit zamanlı | 22.7 ± 0.5 | 159.9 ± 0.4 | 1.23 | 43.7 | 2330 | 4.13 ± 0.23 | 0 |
| Normal | Adaptif | 22.7 ± 0.5 | 159.9 ± 0.4 | 1.23 | 43.7 | 2330 | 4.13 ± 0.23 | 0 |
| Ani artış | Sabit zamanlı | 72.2 ± 8.3 | 243.9 ± 10.7 | 2.96 | 38.0 | 2645 | 16.76 ± 2.15 | 0 |
| Ani artış | Adaptif | 34.3 ± 2.7 | 193.2 ± 4.4 | 2.01 | 40.7 | 2698 | 11.39 ± 1.19 | 4 |
| Yan yol | Sabit zamanlı | 36.7 ± 0.1 | 162.8 ± 0.1 | 1.53 | 38.8 | 3133 | 15.68 ± 0.74 | 0 |
| Yan yol | Adaptif | 28.2 ± 0.4 | 152.3 ± 0.2 | 1.34 | 41.2 | 3133 | 11.96 ± 0.27 | 4 |

*Tablo 2. Adaptif kontrolün sabit zamanlıya göre iyileşmesi (%). Pozitif değer adaptifin daha iyi olduğunu gösterir.*

| Senaryo | Bekleme | Seyahat | Zaman kaybı | Duruş | Ort. kuyruk | Yoğun dön. kuyruk | Hız | Throughput |
|---|---|---|---|---|---|---|---|---|
| Normal | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| Ani artış | **+52.5** | +20.8 | +40.2 | +32.2 | +50.3 | +32.0 | +7.1 | +2.0 |
| Yan yol | **+23.0** | +6.5 | +15.3 | +12.1 | +24.2 | +23.8 | +6.3 | 0.0 |

![Metrik karşılaştırması](../results/figures/metrics.png)

*Şekil 3. Senaryo ve mod bazında metrikler. Hata çubukları tohumlar arası standart sapmadır. Açık mavi çubuk Kafka'sız prototiptir.*

![Yüzde iyileşme](../results/figures/improvement.png)

*Şekil 4. Adaptif kontrolün sabit zamanlıya göre yüzde iyileşmesi.*

Ani artış senaryosunda sabit plan, bulvar yönündeki ek talebi taşıyamadı. Yoğun dönem bittikten sonra bile kuyruk yaklaşık
1000 sn daha erimedi (Şekil 5). Adaptif kontrol bu senaryoda her tohumda aynı sırayı izledi:
1. Önce T2 `main_long`'a geçti (1530–1670. sn).
2. Yaklaşık 200 sn sonra kuyruk T1'e taşınca T1 de `main_long`'a geçti.
3. İkisi de kuyruk eriyince sabit plana döndü.

T3'te bulvar kuyruğu hiç yüksek seviyeye çıkmadığı için T3'e dokunulmadı. Kuyruğun yayılması önlendiği için
teleport sayısı da (tıkanıklık nedeniyle simülasyondan çıkarılan araç) koşu başına 1.3'ten 0.3'e düştü.

![Ani artış zaman serisi](../results/figures/timeseries_surge.png)

*Şekil 5. Ani artış senaryosu, tohum 1: kavşakların ana yol kuyruğu. Gölgeli alanlar adaptif kontrolün `main_long` planını kullandığı dönemlerdir.*

Yan yol senaryosunda yan yol talebi T1 ve T3'te birikti. Bu iki kavşak `side_long`'a geçti, T2'nin yan yolu ise orta
seviyede kaldığı için plan değiştirmedi (Şekil 6). İyileşme ani artış senaryosundan küçüktür. Bunun sebebi yan yolun
toplam trafiğin daha küçük bir kısmını oluşturması ve ana yolun yeşil süresinin kısaltılmasının bir bedelinin olmasıdır.

![Yan yol zaman serisi](../results/figures/timeseries_side.png)

*Şekil 6. Yan yol senaryosu, tohum 1: kavşakların yan yol kuyruğu. Turuncu alanlar `side_long` dönemleridir.*

Kafka hattı üzerinden alınan sonuçlar Kafka'sız prototiple neredeyse aynıdır:
- ani artışta bekleme 34.3 sn (prototipte 33.6 sn),
- yan yolda 28.2 sn (prototipte 28.3 sn).

Kararların zamanlaması da birbirine yakındır, en fazla birkaç pencere kayar. Tek fark ani artış
senaryosunun 3. tohumundadır. Orada T1'in kuyruğu eşiğin hemen çevresinde dolaştı. Hat T1'i `main_long`'a geçirdi, prototip ise
geçirmedi. Pencere sınırlarının birkaç saniye kayması bu kadar sınırdaki bir durumda kararı değiştirebilir. Genel tabloda
iki yöntemin sonuçları tohumlar arası standart sapmanın içinde kalır. Bu, hattın getirdiği gecikmenin kontrol
kalitesini bozmadığını gösterir.

Hat üzerinden yapılan koşular, prototipin aksine bit düzeyinde tekrarlanabilir değildir. Mesajların hangi
mikro-batch'e düştüğü gerçek zamana bağlıdır. Ani artış senaryosunun 1. tohumu yeniden çalıştırıldığında ortalama
bekleme 31.29 sn yerine 31.33 sn çıktı. Kararlar aynı kaldı. Fark, raporlanan sonuçları değiştirmeyecek kadar
küçüktür.

### 7.2 Sistem performansı

*Tablo 3. Veri hattı metrikleri, senaryo başına 3 koşu ortalaması. Süreler gerçek zamandadır.*

| Senaryo | Komut/koşu | Hat gecikmesi ort. (ms) | Hat gecikmesi p95 (ms) | Uygulamaya kadar ort. (ms) | Spark pencere gecikmesi (ms) | Ham kayıt/sn | Spark işleme kayıt/sn | Süreklilik |
|---|---|---|---|---|---|---|---|---|
| Normal | 0 | – | – | – | 2583 | 60 | 143 | 1.000 |
| Ani artış | 4 | 2733 | 2814 | 6914 | 2542 | 60 | 147 | 1.000 |
| Yan yol | 4 | 2641 | 2662 | 6498 | 2518 | 60 | 159 | 1.000 |

![Gecikme dağılımı](../results/figures/latency.png)

*Şekil 7. Komut başına hat gecikmesi.*

Tabloda üç tür gecikme var:
- **Hat gecikmesi:** pencerenin son ham kaydının SUMO'da üretilmesinden (`produced_at`) komutun SUMO'ya ulaşmasına kadar geçen süre. Ortalaması
  2.6–2.7 sn'dir.
- **Spark pencere gecikmesi:** bu sürenin yaklaşık 2.5 sn'si Spark'ta geçer. Spark bir pencereyi ancak watermark
  pencere sonunu geçince yayımlar, mikro-batch'ler de 1 sn'de bir tetiklenir. Karar servisinin katkısı 100 ms'nin altındadır.
- **Uygulamaya kadar geçen süre (6.5–6.9 sn):** komutun gelmesinin yanında, planın güvenli geçiş için bir sonraki çevrim
  başını beklemesini de içerir.

Gecikme 100 ms'nin katları halinde ölçülür. Bunun sebebi SUMO'nun komutları her simülasyon adımında bir kez okumasıdır. 10 kat
hızda bir adım 100 ms gerçek zamana denk gelir.

Spark saniyede ortalama 143–159, en fazla yaklaşık 290 kayıt işledi. Bu, gelen yükün (60 kayıt/sn) 2.5 katından fazladır.
Dokuz koşunun hepsinde süreklilik 1.000'dir, yani hiçbir pencere kaybolmadı ya da geç kaldığı için atılmadı.

## 8. Tartışma

**Bulgular.** Adaptif kontrolün faydası talebin dengesizliğine bağlıdır:
- Ani artışta tek bir yön belirgin biçimde baskın olduğu için iyileşme büyüktür (bekleme −%52.5).
- Yan yol senaryosunda iyileşme daha küçüktür (−%23.0).
- Normal trafikte eşikler hiç aşılmadı ve sistem sabit planı bozmadı. Gereksiz müdahale yapmaması da beklenen bir davranıştır.

Throughput neredeyse değişmedi (+%2 ve 0). Talep ağın kapasitesini aşmadığı için araçların hepsi
sonunda ağdan çıkıyor. Kazanç, araçların daha az bekleyerek çıkmasından geliyor.

**Sabit plan hakkında not.** Karşılaştırmada kullanılan sabit plan iki yöne yaklaşık eşit yeşil verir (T1 ve T2'de 39/39 sn, T3'te 35/34 sn). Bu çalışmanın
konusu sabit planı optimize etmek olmadığı için plan olduğu gibi bırakıldı. Normal senaryoda tüm süre `main_long`
kullanılan ek bir deneme ortalama 20.0 sn bekleme verdi (sabit planda 22.7 sn; 3 tohum, komut:
`python experiments/run_sim.py --scenario normal --seed 1 --mode fixed --program main_long`). Yani bulvara baştan daha uzun yeşil veren bir sabit plan
normal trafikte biraz daha iyi olurdu. Raporlanan iyileşme oranları bu eşit bölünmüş sabit plana göredir. Adaptif
sistemin amacı temel planı optimize etmek değil, talep bozulduğunda tepki vermektir.

**Sınırlılıklar:**

- Talep sentetiktir. Gerçek sayım verisiyle kalibrasyon yapılmadı.
- Planlar önceden tanımlı üç seçenekle sınırlıdır. Kavşaklar arası koordinasyon (yeşil dalga) yoktur. Her kavşak kendi
  göstergesine göre karar verir.
- Deneyler tek bilgisayarda, tek Kafka broker'ı ve yerel modda Spark ile yapıldı. 60 kayıt/sn büyük veri ölçeğinin
  çok altındadır. Mimari yatay ölçeklenebilir olsa da, daha fazla kavşakla yük testi yapılmadı.
- Simülasyon 10 kat hızlı oynatıldı. Bu hızda 2.7 sn'lik gerçek gecikme yaklaşık 27 simülasyon saniyesine karşılık
  gelir. Gerçek zamanlı çalışmada gecikmenin gerçek süresi benzer kalırsa, trafiğin bu sürede değişme payı 10 kat
  azalır. Yani deney koşulu kontrol açısından daha zordur. Gerçek zamanlı hızda ayrıca ölçüm yapılmadı.
- Spark pencere gecikmesinin büyük kısmı watermark ve tetikleme aralığından gelir. 90 sn'lik pencere ve 180 sn'lik minimum
  kontrol aralığı yanında bu gecikme küçüktür, ama daha kısa pencereler gerekirse bu ayarlar küçültülmelidir.

## 9. Sonuç

Bu projede SUMO, Kafka, Spark Structured Streaming, ClickHouse ve Grafana tek bir Docker Compose ortamında birleştirildi.
Simülasyondan gelen veri pencere tabanlı olarak işlenip eşik kurallarıyla sinyal planına çevrildi ve simülasyona
geri beslendi. Analiz (Spark) ve kontrol (karar servisi) katmanları ayrı tutuldu, tüm parametreler tek bir yapılandırma
dosyasına alındı. Eşik tabanlı adaptif kontrol, sabit zamanlı kontrole göre ortalama beklemeyi talep artışında %52.5,
yan yol yoğunluğunda %23.0 azalttı. Normal trafikte plana müdahale etmedi. Veri hattı yaklaşık 2.7 sn gecikmeyle ve
kayıpsız çalıştı.

## Kaynaklar ve kullanılan yazılımlar

1. OpenStreetMap katkıcıları. Harita verisi, Open Database License (ODbL). https://www.openstreetmap.org
2. Eclipse SUMO 1.29 (sumo, netconvert, duarouter, randomTrips, TraCI, sumolib). https://eclipse.dev/sumo
3. Apache Kafka 3.9.1. https://kafka.apache.org
4. Apache Spark 3.5.3, Structured Streaming ve Kafka entegrasyonu. https://spark.apache.org
5. ClickHouse 24.8. https://clickhouse.com
6. Grafana 11.3 ve grafana-clickhouse-datasource eklentisi. https://grafana.com
7. confluent-kafka-python 2.6.1, matplotlib.
8. Docker ve Docker Compose.
