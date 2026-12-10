#!/usr/bin/env bash
# Bütün akış deneylerini sırayla çalıştırır (~100 dk). Her biri konuyu boşaltıp kendi checkpoint'iyle başlar.
# ES ve Kibana deneyler sırasında kapalı tutulur (tek makinede belleği paylaşıyorlar, ölçümü bozuyorlar);
# en sonda üretim akışı (deney/uretim_akisi.sh) onları kendisi açar.
#   kullanım: deney/hepsi.sh            · yalnızca bazıları: DENEYLER="watermark yeniden_baslatma" deney/hepsi.sh
set -uo pipefail
cd "$(dirname "$0")/.."
DENEYLER=${DENEYLER:-"watermark yeniden_baslatma kirilma_saat_kaymasi kirilma_kafka:60 kirilma_kafka:360 kirilma_kafka_care kirilma_tepe_yuk kirilma_tepe_yuk_kart uretim_akisi"}
docker compose stop elasticsearch kibana >/dev/null 2>&1 || true
for d in $DENEYLER; do                      # ad[:KAPALI]  — kirilma_kafka:360 → KAPALI=360
  ad=${d%%:*}; arg=${d#*:}; [ "$arg" = "$d" ] && arg=""
  echo "════════ $(date +%T) $d ════════"
  KAPALI=${arg:-60} "deney/$ad.sh" > "kanit/hepsi-${ad}${arg:+-$arg}.log" 2>&1
  echo "→ $(date +%T) $d bitti (çıkış $?) · günlük: kanit/hepsi-${ad}${arg:+-$arg}.log"
done
python3 deney/tuz_gizle.py          # Spark'ın hata günlüğüne döktüğü planlarda IP tuzu görünür — depoya girmesin
