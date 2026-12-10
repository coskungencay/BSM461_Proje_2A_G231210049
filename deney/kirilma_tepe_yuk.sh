#!/usr/bin/env bash
# Z11 kırılma deneyi K2 — tepe yük. Kart: ortalama 1.500 istek/s, tepe çarpanı 8.
# Kitte taban hız 50 olay/s; adımlar: 50 (taban) → 400 (taban × 8 = kartın tepe çarpanı) → 1500 (kartın ortalaması)
# → 3000 → 6000. Her adım ADIM saniye. Akış işi üç sorguyla (bronz, a1, a2) tek makinede çalışır.
# Ölçü: gerçekleşen hız, yığın süresi (deney/tepe_yuk_ozet.py); olay başına uyarı tazeliği — olayın Kafka zaman
# damgasından onu işleyen A1 yığınının bitişine (is/tazelik_olcum.py) — kartın sınırı 30 s.
set -euo pipefail
cd "$(dirname "$0")/.."
GRUP=G231210049; ADIM=${ADIM:-90}; HIZLAR=${HIZLAR:-"50 400 1500 3000 6000"}
# Tek Python üreticisi ~5.200 olay/s'de doyar: kartın tepesi (12.000/s) için PARALEL=3 ETIKET=k2t HIZLAR=12000
# (her üretici hız/PARALEL, ayrı tohumla — aynı tohum aynı olayları üretir, tekrar ayıklama onları atardı)
PARALEL=${PARALEL:-1}; ETIKET=${ETIKET:-k2}
L=kanit/kirilma-deneyi-tepe-yuk$([ "$ETIKET" = k2 ] || echo "-$ETIKET")
docker compose exec -T araclar python servis/kafka_konu.py --kur
rm -f "kanit/akis/ilerleme_$ETIKET.jsonl" "$L-adimlar.txt"
docker compose exec -T spark spark-submit is/akis_is.py --etiket "$ETIKET" --sifirla --es-yok > "$L-akis.log" 2>&1 &
AKIS=$!
until grep -q "akış başladı" "$L-akis.log" 2>/dev/null; do sleep 2; done
for hiz in $HIZLAR; do
  bas=$(date -u +%Y-%m-%dT%H:%M:%S)
  pids=()
  for i in $(seq 1 "$PARALEL"); do
    if [ "$PARALEL" -gt 1 ]; then TOHUM="--tohum $((461000 + i))"; F="$L-uretici-$hiz-$i.log"; else TOHUM=""; F="$L-uretici-$hiz.log"; fi
    docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --hiz $((hiz / PARALEL)) \
        --sure "$ADIM" $TOHUM > "$F" 2>&1 &
    pids+=($!)
  done
  wait "${pids[@]}"
  bit=$(date -u +%Y-%m-%dT%H:%M:%S)
  gonderilen=0
  for f in "$L-uretici-$hiz.log" "$L-uretici-$hiz"-*.log; do
    [ -f "$f" ] && gonderilen=$((gonderilen + $(grep -o 'toplam [0-9.]* olay' "$f" | tr -dc '0-9')))
  done
  echo "$hiz $bas $bit $gonderilen" | tee -a "$L-adimlar.txt"
done
sleep 60                                                     # birikmiş işin erimesini izle
docker compose exec -T spark pkill -INT -f "akis_is.py --etiket $ETIKET" || true
wait $AKIS || true
docker compose exec -T araclar python deney/tepe_yuk_ozet.py --etiket "$ETIKET" --paralel "$PARALEL" | tee "$L-ozet.txt"
docker compose exec -T araclar python deney/yigin_suresi_ozet.py --ek "_$ETIKET" | tee -a "$L-ozet.txt"
docker compose exec -T spark spark-submit is/tazelik_olcum.py --etiket "$ETIKET" --adimlar "$L-adimlar.txt" 2>/dev/null \
    | tee -a "$L-ozet.txt"
