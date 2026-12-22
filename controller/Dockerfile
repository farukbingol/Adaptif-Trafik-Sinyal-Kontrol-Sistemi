# Controller servisi: traffic-indicators -> eşik kuralları -> control-commands
FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.6.1
WORKDIR /app
COPY common/ common/
COPY controller/ controller/
COPY config/ config/
ENV PYTHONUNBUFFERED=1
CMD ["python", "controller/service.py"]
