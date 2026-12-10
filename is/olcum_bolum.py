# -*- coding: utf-8 -*-
"""Z3 — bölüm anahtarı adayları, sıcak nokta ölçümü, çözüm (bileşik anahtar / tuzlama) önce-sonra, tekrar etkisi.

  docker compose exec spark spark-submit is/olcum_bolum.py [--tekrar 3]

Ölçü: 8 bölüme dağıtınca en dolu bölüm ÷ ortalama (1,0 = kusursuz denge). Spark'ın hashpartitioning'i ile aynı
fonksiyon kullanılır: pmod(hash(anahtar), 8).

Çarpıklığın gerçekten zarar verdiği işlem: anahtar başına SIRALI işlem (pencere fonksiyonu). groupBy+count'ta
Spark ön-toplama (partial aggregation) yaptığı için sıcak anahtar ağa tek satır olarak gider; ama
"her IP'nin ardışık iki isteği arasındaki süre" (bot tespiti) bir IP'nin bütün satırlarını tek görevde
sıralamayı gerektirir. Önce: partitionBy(ip_takma). Sonra: partitionBy(ip_takma, tarih) — sıcak IP 14 güne bölünür.
"""
import argparse, os, statistics, sys, time
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F, Window
from hat.proje import DELTA, HAM
from hat.olcum import kaydet
from log_ortak import SEMA

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=5)
a = ap.parse_args()
spark = (SparkSession.builder.appName("olcum-bolum")
         .config("spark.sql.adaptive.coalescePartitions.enabled", "false")   # 8 bölüm sabit kalsın: çarpıklık görünsün
         .config("spark.sql.adaptive.skewJoin.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
olay = spark.read.format("delta").load(DELTA)
toplam = olay.count()
B = 8


def denge(df, anahtar_ifadesi, ad):
    k = df.select(anahtar_ifadesi.alias("k"))
    en_buyuk = k.groupBy("k").count().agg(F.max("count")).first()[0]
    farkli = k.select("k").distinct().count()
    bolum = k.groupBy(F.expr(f"pmod(hash(k), {B})").alias("b")).count().collect()
    sayilar = [r["count"] for r in bolum] + [0] * (B - len(bolum))
    oran = max(sayilar) / (sum(sayilar) / B)
    kaydet("Z3", f"[{ad}] farklı anahtar sayısı", farkli, "anahtar")
    kaydet("Z3", f"[{ad}] en büyük anahtarın payı", 100 * en_buyuk / toplam, "%")
    kaydet("Z3", f"[{ad}] {B} bölümde en dolu ÷ ortalama", oran, "kat")
    return oran


# ── 1. Aday anahtarlar ────────────────────────────────────────────────────
for ad, ifade in [("ip (özet)", F.col("ip_takma")), ("rota", F.col("rota")), ("yol", F.col("yol")),
                  ("tarih", F.col("tarih").cast("string")), ("saat_tr", F.col("saat_tr").cast("string")),
                  ("durum", F.col("durum").cast("string")),
                  ("ip + tarih (bileşik)", F.concat_ws("|", "ip_takma", F.col("tarih").cast("string"))),
                  ("ip + tuz(8)", F.concat_ws("#", "ip_takma", F.expr("pmod(xxhash64(olay_zamani, sure_ms), 8)")))]:
    denge(olay, ifade, ad)

# ilk 15 IP'nin payı (veri merkezi IP'leri)
ilk15 = olay.groupBy("ip_takma").count().orderBy(F.desc("count")).limit(15).agg(F.sum("count")).first()[0]
kaydet("Z3", "en yoğun 15 IP'nin trafik payı", 100 * ilk15 / toplam, "%")

# ── 2. Çarpıklığın zarar verdiği iş: IP başına ardışık istek aralığı ────────
def ardisik(bolum_anahtari):
    w = Window.partitionBy(*bolum_anahtari).orderBy("olay_zamani")
    (olay.select("ip_takma", "tarih", "olay_zamani")
         .withColumn("aralik_s", F.col("olay_zamani").cast("double") - F.lag(F.col("olay_zamani").cast("double")).over(w))
         .groupBy("ip_takma").agg(F.avg("aralik_s"))
         .write.mode("overwrite").format("noop").save())


for ad, anahtar in [("önce: partitionBy(ip)", ["ip_takma"]), ("sonra: partitionBy(ip, tarih)", ["ip_takma", "tarih"])]:
    ardisik(anahtar)                                   # ısınma
    sureler = []
    for _ in range(a.tekrar):
        t = time.time()
        ardisik(anahtar)
        sureler.append(time.time() - t)
    kaydet("Z3", f"IP başına ardışık aralık işi · {ad}", statistics.median(sureler), "s", a.tekrar,
           f"shuffle 8 bölüm, AQE birleştirme kapalı · {[round(x, 2) for x in sureler]}")
    gorev = olay.repartition(8, *anahtar).groupBy(F.spark_partition_id().alias("p")).count().collect()
    s = [r["count"] for r in gorev]
    kaydet("Z3", f"görev başına satır en çok ÷ ortalama · {ad}", max(s) / (sum(s) / 8), "kat")

# ── 3. Tekrar eden olay sonucu değiştiriyor mu? ───────────────────────────
ham = spark.read.text(HAM)
p = ham.select(F.from_json("value", SEMA).alias("o"), "value")
hata_tekrarli = p.filter(F.col("o.durum") >= 500).count()
hata_tekil = p.dropDuplicates(["value"]).filter(F.col("o.durum") >= 500).count()
kaydet("Z3", "5xx sayısı · tekrar ayıklanmadan", hata_tekrarli, "olay")
kaydet("Z3", "5xx sayısı · tekrar ayıklandıktan sonra", hata_tekil, "olay")
kaydet("Z3", "tekrarın 5xx sayısına etkisi", 100 * (hata_tekrarli - hata_tekil) / hata_tekil, "%")
spark.stop()
