# -*- coding: utf-8 -*-
"""K2 tepe yük deneyinin özeti: her hız adımında üretici hızı ve A1'in en uzun yığını (kanit/olcumler.csv'ye de).
Uyarı tazeliği olay başına is/tazelik_olcum.py'de (MongoDB pencerenin yalnız son hâlini tuttuğu için oradan ölçülmez)."""
import argparse, json, sys
from datetime import datetime
sys.path.insert(0, "/kit")
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="k2")
ap.add_argument("--paralel", type=int, default=1)
a = ap.parse_args()
L = "/kit/kanit/kirilma-deneyi-tepe-yuk" + ("" if a.etiket == "k2" else f"-{a.etiket}")
adimlar = [s.split() for s in open(f"{L}-adimlar.txt")]
ilerleme = [json.loads(s) for s in open(f"/kit/kanit/akis/ilerleme_{a.etiket}.jsonl")]


def zt(s):
    return datetime.fromisoformat(s.replace("Z", "")[:19])


print(f"{'hedef':>6} {'gerçek':>8} {'a1 işleme':>10} {'en uzun yığın':>14}")
for hiz, bas, bit, gonderilen in adimlar:
    b, e = zt(bas), zt(bit)
    sure = (e - b).total_seconds()
    gercek = int(gonderilen) / sure
    a1 = [p for p in ilerleme if p["sorgu"] == f"a1_{a.etiket}" and b <= zt(p["zaman"]) <= e and p["girdi"]]
    islem = sorted(p["islem_hizi"] for p in a1)
    en_uzun = max((p["sure_ms"] for p in a1), default=0) / 1000
    print(f"{hiz:>6} {gercek:>8.0f} {islem[len(islem) // 2] if islem else 0:>10.0f} {en_uzun:>14.1f}")
    k = f"hedef {hiz} olay/s · gerçekleşen {gercek:.0f} olay/s · {sure:.0f} s" + (f" · {a.paralel} üretici paralel" if a.paralel > 1 else "")
    kaydet("Z11", f"tepe yük {hiz}/s: gerçekleşen üretici hızı", gercek, "olay/s", kosul=k)
    kaydet("Z11", f"tepe yük {hiz}/s: en uzun yığın süresi (a1)", en_uzun, "s", kosul=k + " · tetik 10 s")
