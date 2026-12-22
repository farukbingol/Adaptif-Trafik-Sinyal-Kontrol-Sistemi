# Spark Structured Streaming işi: traffic-raw -> pencereli göstergeler -> traffic-indicators + ClickHouse
FROM spark:3.5.3-python3
USER root
# Kafka kaynağı/çıkışı için gerekli jar'lar (çalışma anında internet gerektirmesin diye imaja gömülür)
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars && for j in \
      org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ; do \
      wget -q "$MAVEN/$j" || curl -fsSLO "$MAVEN/$j" || exit 1; done
WORKDIR /app
COPY common/__init__.py common/config.py common/clickhouse.py common/
COPY spark/ spark/
COPY config/ config/
RUN mkdir -p /checkpoints && chown -R spark /checkpoints /app
USER spark
ENV PYTHONUNBUFFERED=1
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", "/app/spark/indicators_job.py"]
