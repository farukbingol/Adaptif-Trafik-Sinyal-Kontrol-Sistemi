"""Kafka yardımcıları (confluent-kafka)."""
import time

from confluent_kafka.admin import AdminClient


def wait_for_kafka(bootstrap, topics=(), timeout=180):
    """Broker erişilebilir ve verilen topic'ler oluşturulmuş olana kadar bekler."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    end = time.time() + timeout
    while time.time() < end:
        try:
            existing = admin.list_topics(timeout=5).topics
            if all(t in existing for t in topics):
                return
        except Exception:
            pass
        time.sleep(2)
    raise TimeoutError(f"Kafka hazır değil: {bootstrap} {list(topics)}")
