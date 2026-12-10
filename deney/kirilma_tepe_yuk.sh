#!/usr/bin/env bash
# Z11 kırılma deneyi K2 — tepe yük. Kart: ortalama 1.500 istek/s, tepe çarpanı 8.
# Kitte taban hız 50 olay/s; adımlar: 50 (taban) → 400 (taban × 8 = kartın tepe çarpanı) → 1500 (kartın ortalaması)
# → 3000 → 6000. Her adım ADIM saniye. Akış işi üç sorguyla (bronz, a1, a2) tek makinede çalışır.
# Ölçü (deney/tepe_yuk_ozet.py): gerçekleşen hız (Kafka), Spark işleme hızı, yığın süresi, uyarının tazeliği
# (MongoDB gecikme_s: son olayın varışından sonucun yazılmasına kadar) — kartın sınırı 30 s.
set -euo pipefail
cd "$(dirname "$0")/.."
GRUP=G231210049; ADIM=${ADIM:-90}; HIZLAR=${HIZLAR:-"50 400 1500 3000 6000"}
L=kanit/kirilma-deneyi-tepe-yuk
docker compose exec -T araclar python servis/kafka_konu.py --kur
rm -f kanit/akis/ilerleme_k2.jsonl "$L-adimlar.txt"
docker compose exec -T spark spark-submit is/akis_is.py --etiket k2 --sifirla --es-yok > "$L-akis.log" 2>&1 &
AKIS=$!
until grep -q "akış başladı" "$L-akis.log" 2>/dev/null; do sleep 2; done
for hiz in $HIZLAR; do
  bas=$(date -u +%Y-%m-%dT%H:%M:%S)
  docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --hiz "$hiz" --sure "$ADIM" \
      > "$L-uretici-$hiz.log" 2>&1
  bit=$(date -u +%Y-%m-%dT%H:%M:%S)
  gonderilen=$(grep -o 'toplam [0-9.]* olay' "$L-uretici-$hiz.log" | tr -dc '0-9')
  echo "$hiz $bas $bit $gonderilen" | tee -a "$L-adimlar.txt"
done
sleep 60                                                     # birikmiş işin erimesini izle
docker compose exec -T spark pkill -INT -f "akis_is.py --etiket k2" || true
wait $AKIS || true
docker compose exec -T araclar python deney/tepe_yuk_ozet.py | tee "$L-ozet.txt"
docker compose exec -T araclar python deney/yigin_suresi_ozet.py --ek _k2 | tee -a "$L-ozet.txt"
