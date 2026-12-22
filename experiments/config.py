"""config/experiment.env dosyasını okuyan küçük yardımcı.

Dosyadaki her KEY=VALUE satırı bir ayardır. Aynı isimde bir ortam değişkeni
varsa o kazanır; böylece Docker veya komut satırından değer ezilebilir.
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / "config" / "experiment.env"


def load(path=ENV_FILE):
    cfg = {}
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        cfg[key.strip()] = value.strip()
    for key in cfg:
        if key in os.environ:
            cfg[key] = os.environ[key]
    return cfg


def as_list(value):
    return [v.strip() for v in value.split(",") if v.strip()]


def path(cfg, key):
    """Repo köküne göre verilen yolu mutlak yola çevirir."""
    p = Path(cfg[key])
    return p if p.is_absolute() else ROOT / p


def tls_map(cfg):
    """{'T1': '<tls id>', ...} sözlüğü döndürür."""
    names, ids = as_list(cfg["TLS_NAMES"]), as_list(cfg["TLS_IDS"])
    if len(names) != len(ids):
        raise ValueError("TLS_NAMES ve TLS_IDS aynı uzunlukta olmalı")
    return dict(zip(names, ids))
