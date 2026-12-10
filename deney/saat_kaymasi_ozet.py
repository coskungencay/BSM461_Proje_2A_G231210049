# -*- coding: utf-8 -*-
"""K4 saat kayması deneyinin özeti (kanit/olcumler.csv'ye de).

Asıl soru: gelecek zamanlı 5 olaydan sonra A1 alarmı hâlâ çalışıyor mu? Ölçüler:
  • watermark sıçraması: ardışık iki yığın arasında watermark'ın en büyük ilerlemesi (Spark'ın başlangıçtaki
    1970-01-01 watermark'ı hariç) — normalde ~10 s, saat kaymasında ~2 saat
  • enjeksiyondan sonra MongoDB'de güncellenen GERÇEK ZAMANLI A1 penceresi: (pencere başlangıcı enjeksiyondan en fazla
    40 dk önce ile 10 dk sonrası arasında; gelecekteki sahte pencereler hariç) — koruma kapalıyken 0 bekleniyor
  • numRowsDroppedByWatermark toplamı (kısmi toplam SATIRI sayar, olay değil — §8.4)

  docker compose exec -T araclar python deney/saat_kaymasi_ozet.py --koruma kapali --t0 2026-12-10T18:19:00
  (--t0: enjeksiyon anı, UTC; deney/kirilma_saat_kaymasi.sh zaman günlüğünden)
"""
import argparse, json, sys
from datetime import datetime, timedelta
sys.path.insert(0, "/kit")
from hat.olcum import kaydet
from hat.servis import mongo

ap = argparse.ArgumentParser()
ap.add_argument("--koruma", required=True, choices=["kapali", "acik"])
ap.add_argument("--t0", help="enjeksiyon anı, UTC ISO (verilmezse zaman günlüğünün ilk satırından, TR saati = UTC+3)")
a = ap.parse_args()
if not a.t0:
    import re
    ilk = json.loads(open(f"/kit/kanit/akis/ilerleme_k4{a.koruma}.jsonl").readline())["zaman"][:10]
    saat = re.match(r"(\d\d:\d\d:\d\d)", open(f"/kit/kanit/kirilma-deneyi-saat-kaymasi-{a.koruma}-zaman.log").readline()).group(1)
    a.t0 = (datetime.fromisoformat(f"{ilk}T{saat}") - timedelta(hours=3)).isoformat()
t0 = datetime.fromisoformat(a.t0)


def zt(s):
    return datetime.fromisoformat(s.replace("Z", "")[:19]) if s and not s.startswith("1970") else None


yiginlar = [json.loads(s) for s in open(f"/kit/kanit/akis/ilerleme_k4{a.koruma}.jsonl")]
yiginlar = sorted((y for y in yiginlar if y["girdi"]), key=lambda y: y["yigin"])
sicrama_dk = 0.0
for o, s in zip(yiginlar, yiginlar[1:]):
    if zt(o["watermark"]) and zt(s["watermark"]):
        sicrama_dk = max(sicrama_dk, (zt(s["watermark"]) - zt(o["watermark"])).total_seconds() / 60)
sonra = [y for y in yiginlar if datetime.fromisoformat(y["zaman"].replace("Z", "")[:19]) > t0 + timedelta(seconds=15)]
girdi_sonra = sum(y["girdi"] for y in sonra)
atilan_satir = sum(y["watermark_atilan"] for y in sonra)

db = mongo()
gercek = {"pencere_bas": {"$gte": t0 - timedelta(minutes=40), "$lte": t0 + timedelta(minutes=10)}}
guncellenen = db[f"alarm_5xx_k4{a.koruma}"].count_documents({**gercek, "yazma_zamani": {"$gt": t0 + timedelta(seconds=20)}})
sahte = db[f"alarm_5xx_k4{a.koruma}"].count_documents({"pencere_bas": {"$gt": t0 + timedelta(minutes=60)}})

print(f"koruma {a.koruma}: en büyük watermark sıçraması {sicrama_dk:.1f} dk · enjeksiyondan sonra {len(sonra)} dolu yığın, "
      f"girdi {girdi_sonra} · güncellenen gerçek A1 penceresi {guncellenen} · gelecekteki sahte pencere {sahte} · "
      f"numRowsDroppedByWatermark {atilan_satir}")
k = f"5 olay +120 dk · gelecek koruması {a.koruma} · 50 olay/s · enjeksiyon {a.t0}Z · sonrasında {len(sonra)} yığın, {girdi_sonra} olay"
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: en büyük watermark sıçraması", sicrama_dk, "dk", kosul=k)
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: enjeksiyondan sonra güncellenen A1 penceresi", guncellenen, "pencere", kosul=k)
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: enjeksiyondan sonraki girdi", girdi_sonra, "olay", kosul=k)
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: gelecekteki sahte A1 penceresi", sahte, "pencere", kosul=k)
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: numRowsDroppedByWatermark (enjeksiyondan sonra)", atilan_satir, "kısmi toplam satırı",
       kosul=k)
