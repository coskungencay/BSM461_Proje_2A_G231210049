#!/usr/bin/env bash
# Z7 — atomik yazma deneyi: milyonlarca satırlık bir üzerine yazma yarıda öldürülür (SIGKILL).
#   Delta tablosu  → eski sürüm aynen okunur, yarım yazma commit edilmemiştir
#   çıplak Parquet → eski veri silinmiş, yeni veri yarım: klasör bozuk
# Çıktı: kanit/delta-atomik.txt, kanit/olcumler.csv
set -euo pipefail
cd "$(dirname "$0")/.."
BEKLE=${BEKLE:-8}
rm -f kanit/delta-atomik.txt
docker compose exec -T spark spark-submit is/delta_deneyi.py --adim hazirla
for hedef in delta parquet; do
  rm -f kanit/.yazma-basladi
  echo "→ [$hedef] büyük yazma başlıyor (9 M satır, 48 görev)"
  docker compose exec -T spark spark-submit is/delta_deneyi.py --adim buyuk-yazma --hedef $hedef \
      > "kanit/delta-atomik-$hedef.log" 2>&1 &
  until [ -f kanit/.yazma-basladi ]; do sleep 1; done
  sleep "$BEKLE"
  echo "→ [$hedef] $(date +%T) yazma sürerken SIGKILL"
  docker compose exec -T spark pkill -9 -f "delta_deneyi.py --adim buyuk-yazma" || true
  wait || true
  docker compose exec -T spark spark-submit is/delta_deneyi.py --adim kontrol --hedef $hedef
done
docker compose exec -T spark spark-submit is/delta_deneyi.py --adim vacuum
rm -f kanit/.yazma-basladi
cat kanit/delta-atomik.txt
