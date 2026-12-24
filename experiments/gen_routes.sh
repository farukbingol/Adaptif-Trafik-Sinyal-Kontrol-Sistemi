#!/usr/bin/env bash
# Her seed için arka plan trafiği üretir, her senaryo x seed için rota dosyası yazar.
#   Çıktı: $ROUTE_DIR/<senaryo>_<seed>.rou.xml.gz
# Aynı seed'deki tüm senaryolar AYNI arka plan trafiğini kullanır; sabit ve adaptif
# mod da aynı dosyayı okur. duarouter uyarı/hata verirse script durur.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
set -a; source "$ROOT/config/experiment.env"; set +a
: "${SUMO_HOME:?SUMO_HOME tanımlı olmalı (ör. /usr/share/sumo)}"
PYTHON="${PYTHON:-python3}"

# Göreli yollar: üretilen dosyaların başlığına makineye özgü mutlak yol yazılmasın
cd "$ROOT"
NET="$SUMO_NET"
SC_DIR="$SCENARIO_DIR"
OUT="$ROUTE_DIR"
mkdir -p "$OUT"

for seed in ${SEEDS//,/ }; do
  bg="$OUT/bg_${seed}.trips.xml"
  echo "[seed $seed] arka plan trafiği -> $(basename "$bg")"
  "$PYTHON" "$SUMO_HOME/tools/randomTrips.py" -n "$NET" -o "$bg" \
      --seed "$seed" --begin 0 --end "$DEMAND_END" --period "$BG_PERIOD" \
      --fringe-factor "$BG_FRINGE_FACTOR" --vehicle-class passenger --prefix bg \
      --validate >/dev/null 2>&1   # --validate rotası olmayan yolculukları eler ve yerine yenisini üretir

  for sc in ${SCENARIOS//,/ }; do
    files="$bg,$SC_DIR/normal.flows.xml"
    [[ "$sc" != "normal" ]] && files="$files,$SC_DIR/$sc.flows.xml"
    rou="$OUT/${sc}_${seed}.rou.xml.gz"
    log="$(duarouter -n "$NET" -r "$files" -o "$rou" --seed "$seed" --no-step-log 2>&1)"
    if grep -qiE 'warning|error' <<<"$log"; then
      echo "HATA: duarouter $sc seed=$seed uyarı verdi:"; echo "$log"; exit 1
    fi
    rm -f "${rou%.rou.xml.gz}.rou.alt.xml.gz"
    n=$(zcat "$rou" | grep -c '<vehicle ')
    echo "[seed $seed] $sc -> $(basename "$rou") ($n araç)"
  done
  rm -f "$bg"
done
