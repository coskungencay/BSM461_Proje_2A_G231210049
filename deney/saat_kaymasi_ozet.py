# -*- coding: utf-8 -*-
"""K4 saat kayması deneyinin özeti (kanit/olcumler.csv'ye de): gelecek zamanlı 5 olay watermark'ı ne kadar ileri
itti, sonra kaç doğru olay "geç" sayılıp atıldı, A1 kaç yığın boyunca yeni pencere üretmedi?

  docker compose exec -T araclar python deney/saat_kaymasi_ozet.py --koruma kapali|acik
"""
import argparse, json, sys
from datetime import datetime
sys.path.insert(0, "/kit")
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--koruma", required=True, choices=["kapali", "acik"])
a = ap.parse_args()


def zt(s):
    return datetime.fromisoformat(s.replace("Z", "")[:19]) if s else None


yiginlar = [json.loads(s) for s in open(f"/kit/kanit/akis/ilerleme_k4{a.koruma}.jsonl")]
yiginlar = [y for y in yiginlar if y["girdi"]]
# Yığındaki en büyük watermark sıçraması: enjeksiyondan önce watermark gerçek zamanı ~30 dk geriden izler;
# gelecek zamanlı olay işlenince bir sonraki yığında (olay_zamanı + 120 dk) − 30 dk'ya sıçrar.
sicrama_dk, sicrama_i = 0.0, None
for i in range(1, len(yiginlar)):
    o, s = zt(yiginlar[i - 1]["watermark"]), zt(yiginlar[i]["watermark"])
    if o and s and (s - o).total_seconds() / 60 > sicrama_dk:
        sicrama_dk, sicrama_i = (s - o).total_seconds() / 60, i
sonra = yiginlar[sicrama_i:] if sicrama_i is not None and sicrama_dk > 5 else []
girdi_sonra = sum(y["girdi"] for y in sonra)
atilan_sonra = sum(y["watermark_atilan"] for y in sonra)
atilan_toplam = sum(y["watermark_atilan"] for y in yiginlar)
girdi_toplam = sum(y["girdi"] for y in yiginlar)

print(f"koruma {a.koruma}: {len(yiginlar)} dolu yığın · en büyük watermark sıçraması {sicrama_dk:.1f} dk"
      + (f" (yığın {yiginlar[sicrama_i]['yigin']})" if sicrama_i is not None else ""))
print(f"  sıçramadan sonra: girdi {girdi_sonra} · watermark ile atılan {atilan_sonra}")
print(f"  bütün deney: girdi {girdi_toplam} · atılan {atilan_toplam}")
k = f"5 olay +120 dk · gelecek koruması {a.koruma} · hız 50 olay/s · {len(yiginlar)} dolu yığın"
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: en büyük watermark sıçraması", sicrama_dk, "dk", kosul=k)
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: watermark ile atılan olay", atilan_toplam, "olay", kosul=k + f" · girdi {girdi_toplam}")
kaydet("Z11", f"saat kayması [koruma {a.koruma}]: atılan oranı", 100 * atilan_toplam / max(girdi_toplam, 1), "%", kosul=k)
if sonra:
    kaydet("Z11", f"saat kayması [koruma {a.koruma}]: sıçramadan sonra atılan oranı",
           100 * atilan_sonra / max(girdi_sonra, 1), "%", kosul=k + f" · sıçrama sonrası girdi {girdi_sonra}")
