#!/usr/bin/env bash
# Deneyin tamamı tek komutla: 3 senaryo x 3 seed x 2 mod = 18 koşu + özet + grafikler.
#   ./experiments/run_experiments.sh
# Gereksinimler: SUMO (sumo, duarouter, SUMO_HOME), Python bağımlılıkları (requirements.txt), Docker.
# Süre: sabit koşular ~10 sn (paralel); adaptif koşular SIM_SPEED=10 ile koşu başına ~6.5 dk (sıralı, ~1 saat).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="${PYTHON:-python3}"
export SUMO_HOME="${SUMO_HOME:-/usr/share/sumo}"

echo "== 1/6 rota dosyaları (senaryo x seed)";            ./experiments/gen_routes.sh
echo "== 2/6 sabit zamanlı koşular (9)";                   "$PY" experiments/run_all.py --mode fixed
echo "== 3/6 adaptif koşular, Kafka + Spark + controller hattı (9)"
"$PY" experiments/run_pipeline.py --resume
echo "== 4/6 adaptif prototip koşuları (karşılaştırma için, Kafka'sız)"
"$PY" experiments/run_all.py --mode adaptive
echo "== 5/6 özet tablolar";                               "$PY" experiments/summarize.py
echo "== 6/6 grafikler ve tables.md";                       "$PY" experiments/make_figures.py
