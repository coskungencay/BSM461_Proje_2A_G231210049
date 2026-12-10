#!/usr/bin/env bash
# Z11 kırılma deneyi K4 — saati 2 saat ileri kaymış tek bir sunucu (5 log satırı) bütün akışı kör eder mi?
#   1. tur: gelecek koruması KAPALI  → watermark 2 saat ileri sıçrar, sonraki doğru olaylar "geç" sayılıp atılır
#   2. tur: gelecek koruması AÇIK    → 5 olay ayrılır, akış normal sürer
# Ölçü: kanit/akis/ilerleme_k4*.jsonl içindeki watermark ve watermark_atilan; A1'e yazılan son pencere.
set -euo pipefail
cd "$(dirname "$0")/.."
GRUP=G231210049; HIZ=${HIZ:-50}
for koruma in kapali acik; do
  L=kanit/kirilma-deneyi-saat-kaymasi-$koruma
  docker compose exec -T araclar python servis/kafka_konu.py --kur
  docker compose exec -T spark rm -f "/kit/kanit/akis/ilerleme_k4$koruma.jsonl" 2>/dev/null || true
  rm -f "kanit/akis/ilerleme_k4$koruma.jsonl"
  docker compose exec -T spark spark-submit is/akis_is.py --etiket "k4$koruma" --sifirla --sorgular a1 --es-yok \
      --gelecek-korumasi "$koruma" --sure 240 > "$L-akis.log" 2>&1 &
  AKIS=$!
  until grep -q "akış başladı" "$L-akis.log" 2>/dev/null; do sleep 2; done
  docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --hiz "$HIZ" --sure 200 \
      > "$L-uretici.log" 2>&1 &
  sleep 80
  echo "$(date +%T) → 5 gelecek zamanlı olay (+120 dk)" | tee "$L-zaman.log"
  docker compose exec -T araclar python deney/gelecek_olay.py --adet 5 --ileri-dk 120 | tee -a "$L-zaman.log"
  wait $AKIS || true
  wait || true
  echo "── koruma $koruma: yığın başına watermark ve atılan satır ──" | tee -a "$L-zaman.log"
  python3 - "$koruma" <<'EOF' | tee -a "kanit/kirilma-deneyi-saat-kaymasi-$1-zaman.log"
import json, sys
k = sys.argv[1]
for s in open(f"kanit/akis/ilerleme_k4{k}.jsonl"):
    r = json.loads(s)
    if r["girdi"]:
        print(f"  yığın {r['yigin']:>3}  girdi {r['girdi']:>5}  watermark {r['watermark']}  atılan(toplam) {r['watermark_atilan']}")
EOF
done
