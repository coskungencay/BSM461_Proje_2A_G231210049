#!/usr/bin/env bash
# Z8 — yeniden başlatma deneyi: akış işi çalışırken ÇÖKERTİLİR (SIGKILL — Ctrl+C'den sert: temizlik fırsatı yok),
# 30 s sonra aynı checkpoint ile yeniden başlatılır. Sonra: olay kayboldu mu, iki kez sayıldı mı? (is/dogrula_akis.py)
# Çıktı: kanit/yeniden-baslatma-*.log, kanit/olcumler.csv
set -euo pipefail
cd "$(dirname "$0")/.."
GRUP=G231210049; SURE=${SURE:-240}; HIZ=${HIZ:-50}; OLDUR=${OLDUR:-100}
L=kanit/yeniden-baslatma
docker compose exec -T araclar python servis/kafka_konu.py --kur

echo "→ [1] akış işi başlıyor (bronz + a1), checkpoint s3a://islenmis/_checkpoint/akis_yb/"
docker compose exec -T spark spark-submit is/akis_is.py --etiket yb --sifirla --sorgular bronz,a1 --es-yok \
    > "$L-akis-1.log" 2>&1 &
until grep -q "akış başladı" "$L-akis-1.log" 2>/dev/null; do sleep 2; done

echo "→ [2] üretici: $SURE s, saniyede $HIZ olay"
docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --hiz "$HIZ" --sure "$SURE" \
    > "$L-uretici.log" 2>&1 &
URETICI=$!

sleep "$OLDUR"
echo "→ [3] $(date +%T) akış işi SIGKILL ile öldürülüyor (yığın ortasında olabilir)"
docker compose exec -T spark pkill -9 -f "akis_is.py --etiket yb" || true
sleep 30
echo "→ [4] $(date +%T) aynı checkpoint ile yeniden başlıyor"
docker compose exec -T spark spark-submit is/akis_is.py --etiket yb --sorgular bronz,a1 --es-yok \
    > "$L-akis-2.log" 2>&1 &
AKIS2=$!
wait $URETICI
gonderilen=$(grep -o 'toplam [0-9.]* olay' "$L-uretici.log" | tr -dc '0-9')
echo "→ [5] üretici bitti (gönderilen $gonderilen); işin yetişmesi için 60 s"
sleep 60
docker compose exec -T spark pkill -INT -f "akis_is.py --etiket yb" || true
wait $AKIS2 || true
echo "→ [6] doğrulama"
docker compose exec -T spark spark-submit is/dogrula_akis.py --etiket yb --gonderilen "$gonderilen" \
    --deney "yeniden başlatma (SIGKILL)" | tee "$L-dogrulama.log"
grep -E "yığın|ALARM|❌" "$L-akis-2.log" | head -5 || true
