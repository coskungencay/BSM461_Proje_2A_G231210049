# -*- coding: utf-8 -*-
"""K2 tepe yük deneyinin özeti: her hız adımında üretici, Spark ve uyarı tazeliği (kanit/olcumler.csv'ye de)."""
import json, sys
from datetime import datetime
sys.path.insert(0, "/kit")
from hat.servis import mongo
from hat.olcum import kaydet

L = "/kit/kanit/kirilma-deneyi-tepe-yuk"
adimlar = [s.split() for s in open(f"{L}-adimlar.txt")]
ilerleme = [json.loads(s) for s in open("/kit/kanit/akis/ilerleme_k2.jsonl")]
db = mongo()


def zt(s):
    return datetime.fromisoformat(s.replace("Z", "")[:19])


print(f"{'hedef':>6} {'gerçek':>8} {'a1 işleme':>10} {'en uzun yığın':>14} {'uyarı tazeliği p50/p99/en kötü (s)':>36}")
for hiz, bas, bit, gonderilen in adimlar:
    b, e = zt(bas), zt(bit)
    sure = (e - b).total_seconds()
    gercek = int(gonderilen) / sure
    a1 = [p for p in ilerleme if p["sorgu"] == "a1_k2" and b <= zt(p["zaman"]) <= e and p["girdi"]]
    islem = sorted(p["islem_hizi"] for p in a1)
    en_uzun = max((p["sure_ms"] for p in a1), default=0) / 1000
    g = sorted(d["gecikme_s"] for d in db.alarm_5xx_k2.find({"yazma_zamani": {"$gte": b, "$lte": e}}, {"gecikme_s": 1}))
    if g:
        p50, p99, en = g[len(g) // 2], g[max(0, int(len(g) * 0.99) - 1)], g[-1]
    else:
        p50 = p99 = en = float("nan")
    print(f"{hiz:>6} {gercek:>8.0f} {islem[len(islem) // 2] if islem else 0:>10.0f} {en_uzun:>14.1f} "
          f"{p50:>12.1f} / {p99:.1f} / {en:.1f}")
    k = f"hedef {hiz} olay/s · gerçekleşen {gercek:.0f} olay/s · {sure:.0f} s"
    kaydet("Z11", f"tepe yük {hiz}/s: gerçekleşen üretici hızı", gercek, "olay/s", kosul=k)
    kaydet("Z11", f"tepe yük {hiz}/s: en uzun yığın süresi (a1)", en_uzun, "s", kosul=k + " · tetik 10 s")
    kaydet("Z11", f"tepe yük {hiz}/s: uyarı tazeliği p99", p99, "s", len(g), k + " · kart sınırı 30 s")
