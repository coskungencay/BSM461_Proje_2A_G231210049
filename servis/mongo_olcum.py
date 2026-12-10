# -*- coding: utf-8 -*-
"""Z6 — servis deposu: indeksler ve erişim desenlerinin gecikmesi (kartın sınırı: p99 ≤ 50 ms).

  docker compose exec araclar python servis/mongo_olcum.py [--n 2000]

Erişim desenleri (rapor Tablo 9.1) — her biri N kez, sırayla, ısınmadan sonra; istemci araclar kapsayıcısında
(ağ yolu: kapsayıcıdan kapsayıcıya). explain() ile her sorgunun indeks kullandığı (IXSCAN) da kaydedilir.
"""
import argparse, statistics, sys, time
from datetime import datetime, timedelta, timezone
sys.path.insert(0, "/kit")
from hat.servis import mongo
from hat.olcum import kaydet
from hat.proje import KART

ap = argparse.ArgumentParser()
ap.add_argument("--n", type=int, default=2000)
a = ap.parse_args()
db = mongo()

# ── İndeksler ─────────────────────────────────────────────────────────────
SAKLAMA_S = KART["saklama_gun"] * 86400
db.alarm_5xx.create_index([("pencere_bit", -1)])
db.alarm_5xx.create_index("yazma_zamani", expireAfterSeconds=SAKLAMA_S)          # TTL: kart 30 gün
db.yavas_rota.create_index([("pencere_bas", -1), ("p95_ms", -1)])
db.yavas_rota.create_index([("rota", 1), ("pencere_bas", -1)])
db.yavas_rota.create_index("yazma_zamani", expireAfterSeconds=SAKLAMA_S)
db.toplu_saatlik.create_index([("tarih", 1), ("saat_tr", 1)])
db.toplu_rota.create_index([("hata_5xx", -1)])                                     # S5: en çok 5xx sıralaması
print("✓ indeksler hazır")

son_pencere = db.yavas_rota.find_one(sort=[("pencere_bas", -1)])
if not son_pencere:
    raise SystemExit("❌ yavas_rota boş — önce akış işini çalıştırın")
P = son_pencere["pencere_bas"]
GUN = db.toplu_saatlik.find_one(sort=[("tarih", -1)])["tarih"]

DESENLER = {
    "S1 son pencerenin 5xx oranı ve alarm durumu":
        lambda: db.alarm_5xx.find_one(sort=[("pencere_bit", -1)]),
    "S2 son pencerede en yavaş 5 rota":
        lambda: list(db.yavas_rota.find({"pencere_bas": P}).sort("p95_ms", -1).limit(5)),
    "S3 bir rotanın son 24 saatlik p95 geçmişi":
        lambda: list(db.yavas_rota.find({"rota": "/api/arama", "pencere_bas": {"$gte": P - timedelta(hours=24)}})
                     .sort("pencere_bas", 1)),
    "S4 bir günün saatlik trafik profili (toplu)":
        lambda: list(db.toplu_saatlik.find({"tarih": GUN}).sort("saat_tr", 1)),
    "S5 en çok 5xx üreten 5 rota (toplu)":
        lambda: list(db.toplu_rota.find().sort("hata_5xx", -1).limit(5)),
}
PLANLAR = {
    "S1 son pencerenin 5xx oranı ve alarm durumu": lambda: db.alarm_5xx.find().sort("pencere_bit", -1).limit(1),
    "S2 son pencerede en yavaş 5 rota": lambda: db.yavas_rota.find({"pencere_bas": P}).sort("p95_ms", -1).limit(5),
    "S3 bir rotanın son 24 saatlik p95 geçmişi":
        lambda: db.yavas_rota.find({"rota": "/api/arama", "pencere_bas": {"$gte": P - timedelta(hours=24)}}).sort("pencere_bas", 1),
    "S4 bir günün saatlik trafik profili (toplu)": lambda: db.toplu_saatlik.find({"tarih": GUN}).sort("saat_tr", 1),
    "S5 en çok 5xx üreten 5 rota (toplu)": lambda: db.toplu_rota.find().sort("hata_5xx", -1).limit(5),
}


def asamalar(plan):
    """explain çıktısındaki aşama adları (IXSCAN / COLLSCAN …)."""
    out, d = [], plan["queryPlanner"]["winningPlan"]
    while d:
        out.append(d.get("stage"))
        d = d.get("inputStage") or (d.get("inputStages") or [None])[0]
    return "→".join(s for s in out if s)


with open("/kit/kanit/mongo-olcum.txt", "w", encoding="utf-8") as f:
    f.write(f"belge sayıları: alarm_5xx {db.alarm_5xx.count_documents({})} · yavas_rota {db.yavas_rota.count_documents({})}"
            f" · toplu_saatlik {db.toplu_saatlik.count_documents({})} · toplu_rota {db.toplu_rota.count_documents({})}\n")
    for ad, fn in DESENLER.items():
        for _ in range(100):
            fn()                                            # ısınma
        s = []
        for _ in range(a.n):
            t = time.perf_counter()
            fn()
            s.append((time.perf_counter() - t) * 1000)
        s.sort()
        p50, p99 = s[len(s) // 2], s[int(len(s) * 0.99) - 1]
        plan = asamalar(PLANLAR[ad]().explain()) if ad in PLANLAR else "-"
        satir = f"{ad}: p50 {p50:.2f} ms · p99 {p99:.2f} ms · en kötü {s[-1]:.2f} ms · plan {plan}"
        print(satir)
        f.write(satir + "\n")
        kaydet("Z6", f"{ad} · p50", p50, "ms", a.n, "araclar → mongo kapsayıcısı, sıralı istek")
        kaydet("Z6", f"{ad} · p99", p99, "ms", a.n, f"kart sınırı {KART['servis_ms']} ms · plan {plan}")
