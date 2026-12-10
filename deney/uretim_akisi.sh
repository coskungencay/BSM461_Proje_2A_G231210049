#!/usr/bin/env bash
# Üretim akışı — bütün hat birlikte, kanıt toplamak için süreli (calistir.sh akis'in süreli hâli):
#   üretici (--hiz 50) → Kafka → Spark akış işi (bronz + A1 + A2 → Delta, MongoDB, ES log-metrik)
#                             └→ ES indeksleyici (ayrı tüketici grubu) → web-loglari-*
# Sonra: tam bir kez doğrulaması (dogrula_akis), servis deposu ölçümü (Z6), uyarı tazeliği grafiği (Z8),
# Kibana panosunun ekran görüntüsü (Z9). Çıktı: kanit/uretim-akisi-*.log, kanit/grafik-5-akis.png, kanit/kibana-pano.png
#   kullanım: deney/uretim_akisi.sh            (SURE=900 HIZ=50 varsayılan)
set -euo pipefail
cd "$(dirname "$0")/.."
GRUP=G231210049; SURE=${SURE:-900}; HIZ=${HIZ:-50}
L=kanit/uretim-akisi
docker compose --profile arama --profile pano --profile servis up -d >/dev/null 2>&1
until curl -sf "http://localhost:9200/_cluster/health?wait_for_status=yellow&timeout=5s" >/dev/null; do sleep 3; done
docker compose exec -T araclar python servis/kafka_konu.py --kur

echo "→ [1] akış işi (bronz, a1, a2 → Delta + MongoDB + ES)"
docker compose exec -T spark spark-submit is/akis_is.py --sifirla > "$L-akis.log" 2>&1 &
AKIS=$!
until grep -q "akış başladı" "$L-akis.log" 2>/dev/null; do sleep 2; done

echo "→ [2] ES indeksleyici (tüketici grubu es-indeksleyici)"
docker compose exec -T araclar python servis/es_indeksle.py --kafka > "$L-es-indeksleyici.log" 2>&1 &
ESI=$!

echo "→ [3] üretici: $SURE s, saniyede $HIZ olay"
docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --hiz "$HIZ" --sure "$SURE" \
    > "$L-uretici.log" 2>&1
gonderilen=$(grep -o 'toplam [0-9.]* olay' "$L-uretici.log" | tr -dc '0-9')
echo "→ [4] üretici bitti (gönderilen $gonderilen); Kibana ekran görüntüsü, sonra 60 s yetişme payı"
PROFIL=$(mktemp -d); trap 'rm -rf "$PROFIL"' EXIT
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new --user-data-dir="$PROFIL" --disable-gpu \
    --hide-scrollbars --window-size=1600,1300 --virtual-time-budget=45000 --screenshot=kanit/kibana-pano.png \
    "http://localhost:5601/app/dashboards#/view/bsm461-log-pano?_g=(time:(from:now-30m,to:now))" 2>/dev/null || true
sleep 60
docker compose exec -T spark pkill -INT -f "akis_is.py" || true
docker compose exec -T araclar python deney/durdur.py "es_indeksle.py --kafka" || true   # araclar'da pkill yok
wait $AKIS || true; wait $ESI || true

echo "→ [5] doğrulama, servis deposu ölçümü, uyarı tazeliği"
docker compose exec -T spark spark-submit is/dogrula_akis.py --gonderilen "$gonderilen" --deney "üretim akışı" \
    | tee "$L-dogrulama.log"
docker compose exec -T araclar python servis/mongo_olcum.py | tee "$L-mongo.log"
docker compose exec -T araclar python analiz/akis_grafik.py | tee "$L-grafik.log"
tail -3 "$L-es-indeksleyici.log" || true
docker compose exec -T araclar python deney/durum_ozet.py | tee "$L-durum.log"
docker compose exec -T araclar python deney/gecici_alarm_ozet.py --gunluk "$L-akis.log" --deney "üretim akışı" \
    | tee "$L-gecici-alarm.log"   # pencere dolmadan yazılan alarmlar (rapor §8.6)
docker compose exec -T araclar python deney/yigin_suresi_ozet.py | tee "$L-yigin-suresi.log"
docker compose exec -T spark spark-submit is/tazelik_olcum.py 2>/dev/null | tee "$L-tazelik.log"   # olay başına tazelik
python3 deney/kaynak_baskisi.py --not "üretim akışı sonunda (ES + Kibana açık)" || true
