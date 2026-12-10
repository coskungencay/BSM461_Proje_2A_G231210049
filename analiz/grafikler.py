# -*- coding: utf-8 -*-
"""Z10 — iki toplu soruyu cevaplayan grafikler + A1 uyarı eşiğinin toplu veriden türetilmesi.

  docker compose exec araclar python analiz/grafikler.py

Girdi: analiz/veri/*.csv (is/toplu_is.py'nin küçültülmüş çıktıları). Çıktı: kanit/grafik-*.png, ölçümler.
  Grafik 1 (T1): günün saatine göre trafik + gün × saat 5xx oranı ısı haritası
  Grafik 2 (T2): rota başına 5xx sayısı ve p95 süre
  Grafik 3 (T2): trafik kaynağı — kurum türü × bot
  Grafik 4 (A1 eşiği): 5 dakikalık pencerelerde 5xx oranının dağılımı ve seçilen eşik
"""
import sys
sys.path.insert(0, "/kit")
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from hat.olcum import kaydet

V = "/kit/analiz/veri"
K = "/kit/kanit"
plt.rcParams.update({"figure.dpi": 150, "font.size": 9, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.alpha": 0.25})
MAVI, TURUNCU, KIRMIZI, GRI = "#2f5d8c", "#d9822b", "#c23b3b", "#8a8a8a"

# ── Grafik 1 — T1: saat deseni ────────────────────────────────────────────
s = pd.read_csv(f"{V}/saatlik.csv")
s["tarih"] = pd.to_datetime(s["tarih"])
gun_sayisi = s["tarih"].nunique()
profil = s.groupby("saat_tr").agg(istek=("istek", "mean"), hata=("hata_5xx", "sum"), toplam=("istek", "sum"))
profil["oran"] = profil["hata"] / profil["toplam"]
isi = s.pivot_table(index="tarih", columns="saat_tr", values="oran_5xx").sort_index()

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 3.8), gridspec_kw={"width_ratios": [1, 1.25]})
ax1.bar(profil.index, profil["istek"] / 3600, color=MAVI, width=0.8)
ax1.set_xlabel("saat (Türkiye)")
ax1.set_ylabel("ortalama istek / s")
ax1.set_title(f"(a) Saate göre trafik ({gun_sayisi} günün ortalaması)")
ax1.set_xticks(range(0, 24, 3))
im = ax2.imshow(isi.values * 100, aspect="auto", cmap="Reds", vmin=0, vmax=min(40, isi.values.max() * 100))
ax2.set_yticks(range(len(isi.index)), [d.strftime("%d.%m ") + "Pzt Sal Çar Per Cum Cmt Paz".split()[d.weekday()] for d in isi.index], fontsize=7)
ax2.set_xticks(range(0, 24, 3), range(0, 24, 3))
ax2.set_xlabel("saat (Türkiye)")
ax2.set_title("(b) 5xx oranı (%) — gün × saat")
ax2.grid(False)
fig.colorbar(im, ax=ax2, fraction=0.04, pad=0.02)
fig.tight_layout()
fig.savefig(f"{K}/grafik-1-saat-deseni.png")
yogun = profil["istek"].idxmax()
sakin = profil["istek"].idxmin()
kaydet("Z10", "en yoğun saat (TR) ortalama istek hızı", profil["istek"].max() / 3600, "istek/s", kosul=f"saat {yogun}:00")
kaydet("Z10", "en sakin saat (TR) ortalama istek hızı", profil["istek"].min() / 3600, "istek/s", kosul=f"saat {sakin}:00")
kaydet("Z10", "yoğun ÷ sakin saat oranı", profil["istek"].max() / profil["istek"].min(), "kat")
# her günün en kötü saati (günlük hata patlaması)
en_kotu = s.loc[s.groupby("tarih")["oran_5xx"].idxmax(), ["tarih", "saat_tr", "oran_5xx"]]
for _, r in en_kotu.iterrows():
    kaydet("Z10", f"günün en yüksek saatlik 5xx oranı · {r['tarih']:%Y-%m-%d}", 100 * r["oran_5xx"], "%", kosul=f"saat {int(r['saat_tr'])}:00 TR")
normal_oran = s.loc[~s.index.isin(en_kotu.index), "hata_5xx"].sum() / s.loc[~s.index.isin(en_kotu.index), "istek"].sum()
kaydet("Z10", "patlama saatleri dışında 5xx oranı", 100 * normal_oran, "%")

# ── Grafik 2 — T2: rotalar ────────────────────────────────────────────────
r = pd.read_csv(f"{V}/rota.csv").sort_values("hata_5xx")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 3.8), sharey=True)
ax1.barh(r["rota"], r["hata_5xx"], color=KIRMIZI)
ax1.set_xlabel("5xx sayısı (14 gün)")
ax1.set_title("(a) Rota başına 5xx")
ax2.barh(r["rota"], r["p95_ms"], color=TURUNCU, label="p95")
ax2.barh(r["rota"], r["p50_ms"], color=MAVI, label="p50")
ax2.set_xlabel("istek süresi (ms)")
ax2.set_title("(b) Rota başına süre: p50 ve p95")
ax2.legend(loc="lower right")
fig.tight_layout()
fig.savefig(f"{K}/grafik-2-rotalar.png")
for _, x in r.sort_values("p95_ms", ascending=False).head(3).iterrows():
    kaydet("Z10", f"p95 süre · {x['rota']}", x["p95_ms"], "ms", kosul=f"{int(x['istek'])} istek")
medyan_p95 = r["p95_ms"].median()
kaydet("Z10", "rotaların p95 medyanı", medyan_p95, "ms")
for _, x in r.sort_values("hata_5xx", ascending=False).head(3).iterrows():
    kaydet("Z10", f"5xx sayısı · {x['rota']}", x["hata_5xx"], "olay", kosul=f"oran %{100 * x['oran_5xx']:.2f}")

# ── Grafik 3 — T2: trafik kaynağı ─────────────────────────────────────────
k = pd.read_csv(f"{V}/kaynak.csv")
k["bot"] = k["bot"].map({True: "bot", False: "insan", "True": "bot", "False": "insan"}).fillna("bilinmiyor")
p = k.pivot_table(index="kurum_turu", columns="bot", values="istek", aggfunc="sum").fillna(0)
p = p.loc[p.sum(axis=1).sort_values().index]
toplam = p.values.sum()
fig, ax = plt.subplots(figsize=(7, 3))
sol = 0
for kol, renk in [("insan", MAVI), ("bot", TURUNCU), ("bilinmiyor", GRI)]:
    if kol in p:
        ax.barh(p.index, 100 * p[kol] / toplam, left=sol, color=renk, label=kol)
        sol = sol + 100 * p[kol] / toplam
ax.set_xlabel("toplam trafiğin yüzdesi")
ax.set_title("Trafik kaynağı: kurum türü (ip_bilgisi join) × istemci türü")
ax.legend(loc="lower right")
fig.tight_layout()
fig.savefig(f"{K}/grafik-3-kaynak.png")
for kt in p.index:
    kaydet("Z10", f"trafik payı · {kt}", 100 * p.loc[kt].sum() / toplam, "%",
           kosul=f"farklı IP {int(k[k['kurum_turu'] == kt]['farkli_ip'].max())}")
bot = k[k["bot"] == "bot"]["istek"].sum() / k[k["bot"] != "bilinmiyor"]["istek"].sum()
kaydet("Z10", "bot trafiği oranı (ajan alanına göre)", 100 * bot, "%")

# ── Grafik 4 — A1 eşiği ───────────────────────────────────────────────────
w = pd.read_csv(f"{V}/pencere_5dk.csv")
w = w[w["istek"] >= 200]                       # akıştaki ALARM_EN_AZ_ISTEK ile aynı süzgeç
o = w["oran_5xx"]
q = {x: o.quantile(x) for x in [0.5, 0.9, 0.99]}
# Günlük büyük patlama dışındaki pencereler: oranın, medyanın 3 katını geçmediği "olağan" bölge
olagan = o[o < 3 * q[0.5]]
esik = round(max(0.10, olagan.max() * 1.25), 3)
fig, ax = plt.subplots(figsize=(7, 3))
ax.hist(o * 100, bins=120, color=MAVI, log=True)
ax.axvline(esik * 100, color=KIRMIZI, ls="--", lw=1.2, label=f"eşik %{esik * 100:.1f}")
ax.set_xlabel("5 dakikalık pencerede 5xx oranı (%)")
ax.set_ylabel("pencere sayısı (log)")
ax.set_title(f"A1 eşiği: {len(o):,} pencere (14 gün, 1 dk kayan)")
ax.legend()
fig.tight_layout()
fig.savefig(f"{K}/grafik-4-esik.png")
kaydet("Z8", "5 dk pencere 5xx oranı · medyan", 100 * q[0.5], "%", kosul=f"{len(o)} pencere")
kaydet("Z8", "5 dk pencere 5xx oranı · p99", 100 * q[0.99], "%")
kaydet("Z8", "olağan pencerelerin en yüksek 5xx oranı", 100 * olagan.max(), "%", kosul="medyanın 3 katından küçük pencereler")
kaydet("Z8", "seçilen A1 eşiği", 100 * esik, "%", kosul="olağan en yüksek × 1,25 (en az %10)")
kaydet("Z8", "eşiği aşan pencere oranı (14 gün)", 100 * (o > esik).mean(), "%")
print(f"✓ grafikler kanit/ altında · önerilen eşik %{esik * 100:.1f}")
