#!/usr/bin/env bash
# Z7 — atomik yazma deneyi: milyonlarca satırlık bir üzerine yazma yarıda öldürülür (SIGKILL).
#   Delta tablosu  → eski sürüm aynen okunur, yarım yazma commit edilmemiştir
#   çıplak Parquet → eski veri silinmiş, yeni veri yarım: klasör bozuk
# Çıktı: kanit/delta-atomik.txt, kanit/olcumler.csv
set -euo pipefail
cd "$(dirname "$0")/.."
BEKLE=${BEKLE:-3}
rm -f kanit/delta-atomik.txt
# Deney klasörlerini sıfırla: Delta üzerine yazma eski sürümün dosyalarını silmez (zaman yolculuğu için tutar),
# önceki koşudan kalan dosyalar "yazma başladı mı?" sayımını bozuyordu.
docker compose exec -T araclar python - <<'PY'
import boto3
s = boto3.resource("s3", endpoint_url="http://s3:8333", aws_access_key_id="bsm461",
                   aws_secret_access_key="bsm461-gizli", region_name="us-east-1")
for kova, onek in [("tablolar", "_deney_atomik_delta/"), ("islenmis", "_deney_atomik_parquet/")]:
    n = sum(1 for _ in s.Bucket(kova).objects.filter(Prefix=onek))
    s.Bucket(kova).objects.filter(Prefix=onek).delete()
    print(f"temizlendi: s3://{kova}/{onek} ({n} nesne)")
PY
docker compose exec -T spark spark-submit is/delta_deneyi.py --adim hazirla
for hedef in delta parquet; do
  rm -f kanit/.yazma-basladi
  echo "→ [$hedef] büyük yazma başlıyor (9 M satır, 48 görev)"
  docker compose exec -T spark spark-submit is/delta_deneyi.py --adim buyuk-yazma --hedef $hedef \
      > "kanit/delta-atomik-$hedef.log" 2>&1 &
  until [ -f kanit/.yazma-basladi ]; do sleep 1; done
  # Sabit bekleme yetmedi (ilk denemede iş yazmaya başlamadan öldü): yazmanın S3'te başladığını görene kadar bekle —
  #   delta  : tablo klasörüne yeni (commit edilmemiş) parça dosyaları düşer
  #   parquet: eski dosyalar silinir, _temporary/ altında görev çıktıları belirir
  docker compose exec -T araclar python - "$hedef" <<'PY'
import sys, time, boto3
h = sys.argv[1]
s = boto3.client("s3", endpoint_url="http://s3:8333", aws_access_key_id="bsm461",
                 aws_secret_access_key="bsm461-gizli", region_name="us-east-1")
kova, onek = ("tablolar", "_deney_atomik_delta/") if h == "delta" else ("islenmis", "_deney_atomik_parquet/")
def listele():
    a = [o["Key"] for p in s.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek) for o in p.get("Contents", [])]
    return a, [k for k in a if k.endswith(".parquet") and "_delta_log" not in k]
t0, n0 = time.time(), len(listele()[1])
print(f"yazmadan önce: {n0} parquet nesnesi")
while time.time() - t0 < 300:
    a, veri = listele()
    if (h == "delta" and len(veri) > n0) or (h == "parquet" and any("_temporary" in k and k.endswith(".parquet") for k in a)):
        print(f"yazma S3'te sürüyor: {len(veri)} parquet nesnesi ({time.time() - t0:.0f} s)"); break
    time.sleep(0.5)
PY
  sleep "$BEKLE"
  echo "→ [$hedef] $(date +%T) yazma sürerken SIGKILL"
  docker compose exec -T spark pkill -9 -f "delta_deneyi.py --adim buyuk-yazma" || true
  wait || true
  docker compose exec -T spark spark-submit is/delta_deneyi.py --adim kontrol --hedef $hedef
done
docker compose exec -T spark spark-submit is/delta_deneyi.py --adim vacuum
rm -f kanit/.yazma-basladi
cat kanit/delta-atomik.txt
