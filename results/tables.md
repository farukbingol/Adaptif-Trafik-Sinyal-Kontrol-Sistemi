# Deney sonuçları

Bu dosya `experiments/make_figures.py` tarafından üretilir; elle düzenlemeyin.

## 1. Trafik metrikleri (3 seed ortalaması ± standart sapma)

| Senaryo | Mod | Bekleme (sn) | Seyahat (sn) | Zaman kaybı (sn) | Duruş/araç | Hız (km/s) | Throughput (araç/sa) | Ort. kuyruk | Yoğun dön. kuyruk | Plan değişikliği | Teleport |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Normal | Sabit zamanlı | 22.7 ± 0.5 | 159.9 ± 0.4 | 50.6 ± 0.5 | 1.23 ± 0.03 | 43.7 ± 0.1 | 2330 | 2.74 ± 0.06 | 4.13 ± 0.23 | 0.0 | 0.0 |
| Normal | Adaptif (Kafka hattı) | 22.7 ± 0.5 | 159.9 ± 0.4 | 50.6 ± 0.5 | 1.23 ± 0.03 | 43.7 ± 0.1 | 2330 | 2.74 ± 0.06 | 4.13 ± 0.23 | 0.0 | 0.0 |
| Normal | Adaptif (prototip) | 22.7 ± 0.5 | 159.9 ± 0.4 | 50.6 ± 0.5 | 1.23 ± 0.03 | 43.7 ± 0.1 | 2330 | 2.74 ± 0.06 | 4.13 ± 0.23 | 0.0 | 0.0 |
| Ana yolda ani artış | Sabit zamanlı | 72.2 ± 8.3 | 243.9 ± 10.7 | 125.8 ± 10.3 | 2.96 ± 0.22 | 38.0 ± 0.7 | 2645 | 9.03 ± 0.83 | 16.76 ± 2.15 | 0.0 | 1.3 |
| Ana yolda ani artış | Adaptif (Kafka hattı) | 34.3 ± 2.7 | 193.2 ± 4.4 | 75.2 ± 4.1 | 2.01 ± 0.20 | 40.7 ± 0.4 | 2698 | 4.49 ± 0.28 | 11.39 ± 1.19 | 4.0 | 0.3 |
| Ana yolda ani artış | Adaptif (prototip) | 33.6 ± 3.9 | 192.4 ± 6.0 | 74.3 ± 5.7 | 1.99 ± 0.27 | 40.9 ± 0.5 | 2697 | 4.34 ± 0.41 | 10.73 ± 1.61 | 3.3 | 0.3 |
| Yan yoldan yüksek katılım | Sabit zamanlı | 36.7 ± 0.1 | 162.8 ± 0.1 | 69.2 ± 0.4 | 1.53 ± 0.03 | 38.8 ± 0.2 | 3133 | 6.07 ± 0.09 | 15.68 ± 0.74 | 0.0 | 0.0 |
| Yan yoldan yüksek katılım | Adaptif (Kafka hattı) | 28.2 ± 0.4 | 152.3 ± 0.2 | 58.6 ± 0.4 | 1.34 ± 0.02 | 41.2 ± 0.0 | 3133 | 4.60 ± 0.07 | 11.96 ± 0.27 | 4.0 | 0.0 |
| Yan yoldan yüksek katılım | Adaptif (prototip) | 28.3 ± 0.5 | 152.3 ± 0.2 | 58.7 ± 0.5 | 1.34 ± 0.02 | 41.2 ± 0.0 | 3132 | 4.61 ± 0.07 | 11.96 ± 0.27 | 4.0 | 0.0 |


## 2. Adaptif kontrolün sabit zamanlıya göre iyileşmesi (%)

Pozitif değer adaptif kontrolün daha iyi olduğunu gösterir. Bekleme, seyahat, zaman kaybı, duruş ve kuyrukta azalma; hız ve throughput'ta artış.

| Senaryo | Mod | Ort. bekleme (sn) | Ort. seyahat süresi (sn) | Ort. zaman kaybı (sn) | Araç başına duruş | Ort. kuyruk (araç) | Yoğun dönem kuyruğu (araç) | Ort. hız (km/s) | Throughput (araç/saat) |
|---|---|---|---|---|---|---|---|---|---|
| Normal | Adaptif (Kafka hattı) | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 |
| Normal | Adaptif (prototip) | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 | +0.0 |
| Ana yolda ani artış | Adaptif (Kafka hattı) | +52.5 | +20.8 | +40.2 | +32.2 | +50.3 | +32.0 | +7.1 | +2.0 |
| Ana yolda ani artış | Adaptif (prototip) | +53.5 | +21.1 | +40.9 | +32.8 | +51.9 | +36.0 | +7.5 | +2.0 |
| Yan yoldan yüksek katılım | Adaptif (Kafka hattı) | +23.0 | +6.5 | +15.3 | +12.1 | +24.2 | +23.8 | +6.3 | -0.0 |
| Yan yoldan yüksek katılım | Adaptif (prototip) | +22.9 | +6.5 | +15.2 | +12.1 | +24.1 | +23.8 | +6.2 | -0.0 |


## 3. Sistem metrikleri (Kafka + Spark + controller hattı, senaryo başına 3 koşu ortalaması)

Süreler gerçek zamandadır; simülasyon SIM_SPEED kat hızlı oynatılır. SUMO komutları her simülasyon adımında bir kez okuduğundan hat gecikmesinin ölçüm çözünürlüğü bir adımın gerçek süresidir (SIM_SPEED=10 için 100 ms). 'Uygulamaya kadar' süresi, planın güvenli geçiş için çevrim başını beklemesini de içerir. Normal senaryoda eşik aşılmadığı için komut üretilmez; gecikme ölçülmez.

| Senaryo | Komut/koşu | Hat gecikmesi ort. (ms) | Hat p95 (ms) | Uygulamaya kadar ort. (ms) | Spark pencere gecikmesi (ms) | Ham kayıt/sn | Spark işleme kayıt/sn | Süreklilik (min) |
|---|---|---|---|---|---|---|---|---|
| Normal | 0.0 | - | - | - | 2583 | 60 | 143 | 1.000 (1.000) |
| Ana yolda ani artış | 4.0 | 2733 | 2814 | 6914 | 2542 | 60 | 147 | 1.000 (1.000) |
| Yan yoldan yüksek katılım | 4.0 | 2641 | 2662 | 6498 | 2518 | 60 | 159 | 1.000 (1.000) |


## 4. Eşik kalibrasyonu (sabit zamanlı koşular, şerit başına kuyruk)

Her kavşak ve grup için 90 sn pencere göstergesinin dağılımı, 3 seed birlikte. Yoğun dönem: PEAK_BEGIN-PEAK_END. CTRL_Q_HIGH ve CTRL_Q_LOW bu tablodan seçildi.

| Senaryo | Kavşak | Grup | Tüm süre p99 | Tüm süre en yüksek | Yoğun dönem medyan | Yoğun dönem p90 |
|---|---|---|---|---|---|---|
| Normal | T1 | ana | 1.0 | 1.2 | 0.6 | 0.8 |
| Normal | T1 | yan | 1.0 | 1.0 | 0.7 | 0.9 |
| Normal | T2 | ana | 2.1 | 2.3 | 0.9 | 1.4 |
| Normal | T2 | yan | 0.8 | 0.9 | 0.3 | 0.6 |
| Normal | T3 | ana | 0.5 | 0.5 | 0.3 | 0.4 |
| Normal | T3 | yan | 0.4 | 0.5 | 0.3 | 0.4 |
| Ana yolda ani artış | T1 | ana | 7.8 | 8.7 | 4.4 | 6.5 |
| Ana yolda ani artış | T1 | yan | 1.0 | 1.1 | 0.7 | 0.9 |
| Ana yolda ani artış | T2 | ana | 13.4 | 14.1 | 5.9 | 12.4 |
| Ana yolda ani artış | T2 | yan | 0.8 | 0.9 | 0.3 | 0.6 |
| Ana yolda ani artış | T3 | ana | 1.0 | 1.2 | 0.7 | 0.9 |
| Ana yolda ani artış | T3 | yan | 0.4 | 0.4 | 0.3 | 0.3 |
| Yan yoldan yüksek katılım | T1 | ana | 0.9 | 1.0 | 0.6 | 0.8 |
| Yan yoldan yüksek katılım | T1 | yan | 6.6 | 6.9 | 5.5 | 6.3 |
| Yan yoldan yüksek katılım | T2 | ana | 2.1 | 2.2 | 0.8 | 1.4 |
| Yan yoldan yüksek katılım | T2 | yan | 1.8 | 2.1 | 1.1 | 1.4 |
| Yan yoldan yüksek katılım | T3 | ana | 0.5 | 0.6 | 0.4 | 0.5 |
| Yan yoldan yüksek katılım | T3 | yan | 8.1 | 8.3 | 5.6 | 7.3 |
