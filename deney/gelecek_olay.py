# -*- coding: utf-8 -*-
"""Z11 kırılma deneyi — saati ileri kaymış bir sunucu.

Bir web sunucusunun saati (NTP bozuk) 2 saat ileride. Bu sunucudan gelen birkaç log satırının olay_zamani
"gelecekte"dir. Watermark = görülen en büyük olay_zamani − 30 dk olduğu için tek bir gelecek olay watermark'ı
2 saat ileri iter: sonraki bütün DOĞRU zamanlı olaylar "geç" sayılır ve atılır — pano susar, uyarı çıkmaz.

  docker compose exec araclar python deney/gelecek_olay.py --adet 5 --ileri-dk 120

Korunma (is/akis_is.py, --gelecek-korumasi acik): olay_zamani > Kafka'ya varış + 60 s ise olay analizden
ayrılır (bronzda 'gelecek' işaretiyle kalır), watermark'ı etkileyemez.
"""
import argparse, json, random, sys
from datetime import datetime, timedelta, timezone
sys.path.insert(0, "/kit")
from confluent_kafka import Producer
from hat.proje import KONU

ap = argparse.ArgumentParser()
ap.add_argument("--adet", type=int, default=5)
ap.add_argument("--ileri-dk", type=int, default=120)
a = ap.parse_args()
p = Producer({"bootstrap.servers": "kafka:29092", "acks": "all", "enable.idempotence": True})
an = datetime.now(timezone.utc) + timedelta(minutes=a.ileri_dk)
for i in range(a.adet):
    o = {"olay_zamani": an.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
         "ip": "10.99.99.7", "yontem": "GET", "yol": "/", "durum": 200, "bayt": 512,
         "sure_ms": round(random.uniform(20, 60), 1), "ajan": "Mozilla/5.0 (saati-kaymis-sunucu)"}
    p.produce(KONU, key=o["ip"].encode(), value=json.dumps(o, ensure_ascii=False).encode())
p.flush(10)
print(f"✓ {a.adet} olay gönderildi: olay_zamani = şimdi + {a.ileri_dk} dk ({o['olay_zamani']})")
