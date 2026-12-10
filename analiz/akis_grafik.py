# -*- coding: utf-8 -*-
"""Akış hattının çıktısından grafik (Z10, isteğe bağlı madde): A1 5xx oranı + alarm, uyarı tazeliği, A2 en yavaş rota.

  docker compose exec araclar python analiz/akis_grafik.py [--ek ""]

Kaynak: MongoDB (alarm_5xx, yavas_rota) — yani servis deposunun kendisi; çıktı kanit/grafik-5-akis.png
"""
import argparse, math, sys
sys.path.insert(0, "/kit")
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from hat.servis import mongo
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--ek", default="", help="koleksiyon eki (deney etiketi), üretim için boş")
a = ap.parse_args()
db = mongo()
EK = f"_{a.ek}" if a.ek else ""
a1 = pd.DataFrame(list(db[f"alarm_5xx{EK}"].find({}, {"_id": 0})))
a2 = pd.DataFrame(list(db[f"yavas_rota{EK}"].find({}, {"_id": 0})))
if a1.empty:
    raise SystemExit("❌ alarm_5xx boş — önce akış işini çalıştırın")
a1 = a1.sort_values("pencere_bas")
plt.rcParams.update({"figure.dpi": 150, "font.size": 9, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.alpha": 0.25})
fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(12, 3.6), gridspec_kw={"width_ratios": [1.4, 1, 1]})
ax1.plot(a1["pencere_bas"], 100 * a1["oran_5xx"], color="#2f5d8c", lw=1)
al = a1[a1["alarm"]]
ax1.scatter(al["pencere_bas"], 100 * al["oran_5xx"], color="#c23b3b", s=10, zorder=3, label=f"alarm ({len(al)} pencere)")
ax1.axhline(100 * a1["esik"].iloc[-1], color="#c23b3b", ls="--", lw=1, label=f"eşik %{100 * a1['esik'].iloc[-1]:.1f}")
ax1.set_title("(a) A1: 5 dk pencerede 5xx oranı")
ax1.set_ylabel("%")
ax1.legend(fontsize=7)
ax1.tick_params(axis="x", labelrotation=30, labelsize=7)
g = a1["gecikme_s"].dropna()
ax2.hist(g, bins=40, color="#2f5d8c")
ax2.axvline(30, color="#c23b3b", ls="--", lw=1, label="kart sınırı 30 s")
ax2.set_title("(b) Uyarı tazeliği (yazma − son varış)")
ax2.set_xlabel("s")
ax2.legend(fontsize=7)
if not a2.empty:
    son = a2[a2["pencere_bas"] == a2["pencere_bas"].max() - pd.Timedelta(minutes=1)]
    son = son if not son.empty else a2[a2["pencere_bas"] == a2["pencere_bas"].max()]
    son = son.sort_values("p95_ms")
    ax3.barh(son["rota"], son["p95_ms"], color="#d9822b")
    ax3.set_title(f"(c) A2: {son['pencere_bas'].iloc[0]:%H:%M} penceresinde p95")
    ax3.set_xlabel("ms")
fig.tight_layout()
fig.savefig("/kit/kanit/grafik-5-akis.png")
g = g.sort_values().values
kaydet("Z8", "uyarı tazeliği p50 (üretim akışı)", g[len(g) // 2], "s", len(g), "A1 pencere yazımları · tetik 10 s")
kaydet("Z8", "uyarı tazeliği p99 (üretim akışı)", g[max(0, math.ceil(len(g) * 0.99) - 1)], "s", len(g), "kart sınırı 30 s")
kaydet("Z8", "uyarı tazeliği en kötü (üretim akışı)", g[-1], "s", len(g), "kart sınırı 30 s")
kaydet("Z8", "uyarı tazeliği 30 s'yi aşan pencere (üretim akışı)", int((g > 30).sum()), "pencere", len(g), "kart sınırı 30 s")
kaydet("Z8", "üretim akışında alarm veren pencere", len(al), "pencere", kosul=f"{len(a1)} pencere içinde")
print("✓ kanit/grafik-5-akis.png")
