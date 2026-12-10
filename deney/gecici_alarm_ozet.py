# -*- coding: utf-8 -*-
"""Geçici alarm: akış işi bir pencereyi daha dolmadan "alarm" diye yazdı mı? (Z8, rapor §8.6)

Update kipinde A1 her tetikte pencerenin o ana kadarki 5xx oranını yazar. Akış işinin günlüğündeki her
"🚨 ALARM" satırı bir yığının yazdığı alarmdır. Bu betik o satırları pencere pencere toplar ve aynı pencerenin
MongoDB'deki son hâliyle karşılaştırır: son hâli alarm değilse o alarm geçicidir (pencere dolmadan verilmiş).

  docker compose exec araclar python deney/gecici_alarm_ozet.py --gunluk kanit/uretim-akisi-akis.log --deney "üretim akışı"
"""
import argparse, os, re, sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from hat.olcum import kaydet, KOK
from hat.servis import mongo

ap = argparse.ArgumentParser()
ap.add_argument("--gunluk", default="kanit/uretim-akisi-akis.log")
ap.add_argument("--deney", default="üretim akışı")
ap.add_argument("--koleksiyon", default="alarm_5xx")
a = ap.parse_args()

DESEN = re.compile(r"ALARM\s+(\d\d:\d\d)–(\d\d:\d\d) UTC\s+5xx oranı %([\d.]+) > eşik %[\d.]+\s+\((\d+)/(\d+)\)")
yol = a.gunluk if os.path.isabs(a.gunluk) else os.path.join(KOK, a.gunluk)
alarmlar = {}                                   # pencere başı (UTC SS:DD) → yazım sırasıyla [(oran %, istek)]
for satir in open(yol, encoding="utf-8"):
    m = DESEN.search(satir)
    if m:
        alarmlar.setdefault(m.group(1), []).append((float(m.group(3)), int(m.group(5))))

db = mongo()[a.koleksiyon]
gecici = []
for bas, yazimlar in alarmlar.items():
    son = db.find_one({"_id": {"$regex": f"T{bas}$"}}, sort=[("pencere_bas", -1)])
    if son is None:
        print(f"⚠️  {bas} penceresi {a.koleksiyon} içinde yok — atlandı")
        continue
    print(f"pencere {bas} UTC: {len(yazimlar)} alarm yazımı · ilk %{yazimlar[0][0]} ({yazimlar[0][1]} istek) · "
          f"son hâli %{100 * son['oran_5xx']:.1f} ({son['istek']} istek) · son hâlde alarm: {son['alarm']}")
    if not son["alarm"]:
        gecici.append((bas, yazimlar, son))

DENEY = a.deney
pencereler = ", ".join(f"{b} UTC" for b, *_ in gecici)
kaydet("Z8", f"{DENEY}: geçici alarm veren pencere", len(gecici), "pencere",
       kosul=f"son hâli alarm olmayan ama günlükte ALARM yazılan pencereler: {pencereler or 'yok'} · {a.gunluk}")
kaydet("Z8", f"{DENEY}: geçici alarm yazımı", sum(len(y) for _, y, _ in gecici), "yığın",
       kosul="her ALARM satırı bir yığının yazımı (update kipi)")
if gecici:
    bas, yazimlar, son = gecici[0]
    kaydet("Z8", f"{DENEY}: geçici alarmın ilk yazımı · 5xx oranı", yazimlar[0][0], "%", kosul=f"pencere {bas} UTC, ilk ALARM satırı")
    kaydet("Z8", f"{DENEY}: geçici alarmın ilk yazımı · istek", yazimlar[0][1], "istek", kosul=f"pencere {bas} UTC")
    kaydet("Z8", f"{DENEY}: geçici alarm penceresinin son hâli · 5xx oranı", 100 * son["oran_5xx"], "%",
           kosul=f"pencere {bas} UTC, MongoDB {a.koleksiyon} son yazım (yığın {son.get('yigin')})")
    kaydet("Z8", f"{DENEY}: geçici alarm penceresinin son hâli · istek", son["istek"], "istek", kosul=f"pencere {bas} UTC")
