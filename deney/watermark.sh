#!/usr/bin/env bash
# Z8 🔴 watermark deneyi — iki koşul, aynı süre ve aynı hız:
#   kart   : üretici senaryo kartındaki geç oranıyla (%15, en fazla 30 dk)
#   gec03  : --gec-orani 0.3
# Her koşulda konu boşaltılır; Spark deney işi (5 farklı watermark + tekrar ayıklayan üretim ayarı) üreticiyle
# AYNI ANDA canlı çalışır. Çıktı: kanit/watermark-deneyi-*.json|log, kanit/olcumler.csv
#   kullanım: deney/watermark.sh            (SURE=300 HIZ=50 varsayılan)
set -euo pipefail
cd "$(dirname "$0")/.."
GRUP=G231210049; SURE=${SURE:-300}; HIZ=${HIZ:-50}

for kosul in "kart:0.15:" "gec03:0.3:--gec-orani 0.3"; do
  IFS=: read -r etiket oran ekstra <<< "$kosul"
  echo "════ watermark deneyi: $etiket (geç oranı $oran) ════"
  rm -f "kanit/.wm-bitti-$etiket"
  docker compose exec -T araclar python servis/kafka_konu.py --kur
  docker compose exec -T spark rm -rf "/tmp/wm-deney/$etiket"
  docker compose exec -T spark spark-submit is/watermark_deneyi.py --etiket "$etiket" --gec-orani "$oran" \
      --bitis-dosyasi "/kit/kanit/.wm-bitti-$etiket" > "kanit/watermark-deneyi-$etiket.log" 2>&1 &
  SPARK=$!
  until grep -q "deney başladı" "kanit/watermark-deneyi-$etiket.log" 2>/dev/null; do sleep 2; done
  # shellcheck disable=SC2086
  docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --hiz "$HIZ" --sure "$SURE" $ekstra \
      | tee "kanit/watermark-uretici-$etiket.log"
  gonderilen=$(grep -o 'toplam [0-9.]* olay' "kanit/watermark-uretici-$etiket.log" | tr -dc '0-9')
  toplam=$(docker compose exec -T araclar python servis/kafka_konu.py --toplam | tail -1)
  echo "$toplam $gonderilen" > "kanit/.wm-bitti-$etiket"
  echo "→ üretici bitti: gönderilen $gonderilen · konuda $toplam kayıt — Spark'ın yetişmesi bekleniyor"
  wait $SPARK
  tail -n 40 "kanit/watermark-deneyi-$etiket.log"
done
rm -f kanit/.wm-bitti-*
