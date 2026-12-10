#!/usr/bin/env bash
# Z11 kırılma deneyi K1 — tek Kafka düğümü durur.
#   KAPALI=60  : kısa kesinti — üretici tamponlar ve yeniden dener; olay kaybolur mu?
#   KAPALI=360 : üreticinin message.timeout.ms'inden (300 s) uzun kesinti — kit üreticisi teslim hatasını
#                dinlemiyor (on_delivery yok): zaman aşımına uğrayan olaylar SESSİZCE kaybolur mu?
# Ne izlenir: üretici çıktısı, akış işi çıktısı (yığın süreleri, hata), sonra Kafka ↔ bronz ↔ üretici sayıları.
set -euo pipefail
cd "$(dirname "$0")/.."
# SABIR=30 : çare denemesi — akış işi Kafka'ya ulaşamazsa ofset sorgusunu 30 kez, 10 s arayla dener (--kafka-sabir)
GRUP=G231210049; HIZ=${HIZ:-50}; KAPALI=${KAPALI:-60}; SURE=${SURE:-$((KAPALI + 240))}; SABIR=${SABIR:-0}
if [ "$SABIR" -gt 0 ]; then EK="-sabir$SABIR"; DENEY="Kafka ${KAPALI} s kapalı, sabır $SABIR"
else EK=""; DENEY="Kafka ${KAPALI} s kapalı"; fi
L=kanit/kirilma-deneyi-kafka-${KAPALI}s$EK
docker compose exec -T araclar python servis/kafka_konu.py --kur
docker compose exec -T spark spark-submit is/akis_is.py --etiket k1 --sifirla --sorgular bronz,a1 --es-yok \
    --kafka-sabir "$SABIR" > "$L-akis.log" 2>&1 &
until grep -q "akış başladı" "$L-akis.log" 2>/dev/null; do sleep 2; done
docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --hiz "$HIZ" --sure "$SURE" \
    > "$L-uretici.log" 2>&1 &
URETICI=$!
sleep 60
echo "$(date +%T) → docker compose stop kafka ($KAPALI s)" | tee "$L-zaman.log"
docker compose stop kafka
sleep "$KAPALI"
echo "$(date +%T) → docker compose start kafka" | tee -a "$L-zaman.log"
docker compose start kafka
until docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null 2>&1; do sleep 2; done
echo "$(date +%T) → Kafka yeniden hazır" | tee -a "$L-zaman.log"
wait $URETICI || true
gonderilen=$(grep -o 'toplam [0-9.]* olay' "$L-uretici.log" | tr -dc '0-9')
sleep 60
# akış işi Kafka kesintisinde ölmüş olabilir (local kipte görev yeniden denenmez) — gerekirse yeniden başlat
if ! docker compose exec -T spark pgrep -f "akis_is.py --etiket k1" >/dev/null; then
  OLDU=1
  echo "$(date +%T) → akış işi kesintide durmuştu; checkpoint'ten yeniden başlatılıyor" | tee -a "$L-zaman.log"
  docker compose exec -T spark spark-submit is/akis_is.py --etiket k1 --sorgular bronz,a1 --es-yok --sure 90 \
      > "$L-akis-2.log" 2>&1 || true
else
  OLDU=0
  docker compose exec -T spark pkill -INT -f "akis_is.py --etiket k1" || true
  wait || true
fi
docker compose exec -T araclar python -c "
import sys; sys.argv = ['deney/kirilma_kafka.sh']; sys.path.insert(0, '/kit'); from hat.olcum import kaydet
kaydet('Z11', '${DENEY}: akış işi kesintide durdu mu', ${OLDU}, '1=evet 0=hayır',
       kosul='durduysa aynı checkpoint ile yeniden başlatıldı')" 
docker compose exec -T spark spark-submit is/dogrula_akis.py --etiket k1 --gonderilen "$gonderilen" \
    --deney "$DENEY" | tee "$L-dogrulama.log"
python3 deney/kafka_kesinti_ozet.py --kapali "$KAPALI" --sabir "$SABIR" | tee -a "$L-zaman.log"
