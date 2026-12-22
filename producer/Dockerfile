# SUMO servisi: headless sumo + TraCI + Kafka producer (experiments/run_sim.py --mode pipeline)
FROM python:3.12-slim
# sumo ikilisinin bağlandığı sistem kütüphaneleri (GUI açılmasa da FOX/X11/GL'ye bağlı derlenmiş)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libx11-6 libxext6 libxrender1 libgl1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*
# SUMO 1.29 (ağ dosyası bu sürümle üretildi); eclipse-sumo paketi sumo programının kendisini içerir.
# 1.29.0.1 = aynı SUMO, sumo-data paketiyle eşleşen kütüphanelerle yeniden paketlenmiş sürüm.
RUN pip install --no-cache-dir eclipse-sumo==1.29.0.1 sumo-data==1.29.0.1 traci==1.29.0 sumolib==1.29.0 confluent-kafka==2.6.1
WORKDIR /app
COPY common/ common/
COPY controller/ controller/
COPY producer/ producer/
COPY experiments/ experiments/
COPY config/ config/
COPY sumo/osm.sumocfg sumo/osm.net.xml.gz sumo/tls.add.xml sumo/osm.view.xml sumo/
COPY sumo/routes/ sumo/routes/
ENV PYTHONUNBUFFERED=1
CMD ["sh", "-c", "python experiments/run_sim.py --mode pipeline --scenario \"$RUN_SCENARIO\" --seed \"$RUN_SEED\""]
