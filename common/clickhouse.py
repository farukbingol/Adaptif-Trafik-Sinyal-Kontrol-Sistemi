"""ClickHouse HTTP arayüzü için küçük istemci (yalnız standart kütüphane).

Satırlar JSONEachRow biçiminde eklenir; tablo şemaları clickhouse/init/01_schema.sql içinde.
"""
import json
import time
from datetime import datetime, timezone
import urllib.parse
import urllib.request


class ClickHouse:
    def __init__(self, cfg):
        self.url = cfg["CLICKHOUSE_URL"].rstrip("/")
        self.db = cfg["CLICKHOUSE_DB"]
        self.auth = {"X-ClickHouse-User": cfg["CLICKHOUSE_USER"],
                     "X-ClickHouse-Key": cfg["CLICKHOUSE_PASSWORD"]}

    def _post(self, query, body=b"", timeout=10):
        qs = urllib.parse.urlencode({"database": self.db, "query": query,
                                     "date_time_input_format": "best_effort",
                                     # 64 bit tamsayılar JSON'da metin değil sayı olarak gelsin
                                     "output_format_json_quote_64bit_integers": 0})
        req = urllib.request.Request(f"{self.url}/?{qs}", data=body, headers=self.auth, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read().decode()

    def insert(self, table, rows):
        if not rows:
            return
        body = "\n".join(json.dumps(r, default=str) for r in rows).encode()
        self._post(f"INSERT INTO {table} FORMAT JSONEachRow", body)

    def query(self, sql):
        return [json.loads(line) for line in self._post(f"{sql} FORMAT JSONEachRow").splitlines()]

    def wait_ready(self, timeout=120):
        end = time.time() + timeout
        while time.time() < end:
            try:
                self._post("SELECT 1")
                return
            except Exception:
                time.sleep(2)
        raise TimeoutError(f"ClickHouse hazır değil: {self.url}")


def dt64(ts):
    """epoch saniye -> ClickHouse DateTime64(3, 'UTC') metni ('2026-12-22 19:00:00.123')."""
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
