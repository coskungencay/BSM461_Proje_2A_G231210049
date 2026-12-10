# -*- coding: utf-8 -*-
"""TOPLU HAT — Şablon 1 (web sunucu logları) · grup G231210049

  ham JSON (s3://ham/log/tarih=…/)
    → tekrar ayıklama → ayrıştırma → kirli kayıt kararı (karantina)
    → türetme + KVKK maskeleme
    → Parquet (s3://islenmis/log/, tarih bölümlü) + Delta (s3://tablolar/log_olay)
    → boyut tablosuyla join (ip_bilgisi, broadcast) → T1 / T2 toplulaştırmaları → Delta + MongoDB

Çalıştırma (kökte):
  docker compose exec spark spark-submit is/toplu_is.py                  # bütün günler (yeniden kurar)
  docker compose exec spark spark-submit is/toplu_is.py --ilk 13         # yalnızca ilk 13 gün (Z7 deneyi: sürüm 0)
  docker compose exec spark spark-submit is/toplu_is.py --gun 2026-12-09 # tek gün ekle/yeniden işle (Delta replaceWhere)
  ek: --ui-bekle 120 (iş bitince Spark UI açık kalsın) · --mongo-yok (servis deposuna yazma)

Toplu sorular:
  T1 (desen)    Günün saatine göre trafik ve 5xx oranı nasıl değişiyor? Günlük hata patlaması var mı?
  T2 (sıralama) En çok 5xx üreten ve en yavaş rotalar hangileri; trafik hangi kaynaklardan (kurum türü, bot) geliyor?
"""
import argparse, os, sys, time
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F
from pyspark import StorageLevel

from hat.proje import (HAM, BOYUT_IP, PARQUET, DELTA, KARANTINA, SAATLIK, ROTA, KAYNAK, PENCERE5, GRUP)
from hat.olcum import kaydet
from log_ortak import ayristir, zenginlestir_ve_maskele, boyut_ip

ap = argparse.ArgumentParser()
g = ap.add_mutually_exclusive_group()
g.add_argument("--ilk", type=int, help="yalnızca ilk N günü işle (Delta sürüm 0 için)")
g.add_argument("--gun", help="tek günü işle: Delta'da o günü atomik olarak değiştirir (replaceWhere)")
ap.add_argument("--kodek", default="zstd", help="Parquet sıkıştırma kodeki (Z2 ölçümüne göre seçildi)")
ap.add_argument("--ui-bekle", type=int, default=0, help="iş bitince Spark UI için kaç saniye beklensin")
ap.add_argument("--mongo-yok", action="store_true")
a = ap.parse_args()

spark = (SparkSession.builder.appName("toplu-log")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.sql.parquet.compression.codec", a.kodek)
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
KOSUL = f"grup {GRUP} · local[*] · {os.cpu_count()} çekirdek · kodek {a.kodek}"


def sure(bas):
    return round(time.time() - bas, 2)


# ── 1. Ham veriyi oku (metin olarak: eksik alan ile boş değeri ayırmak için ham satır gerekir) ──
t0 = time.time()
ham = spark.read.text(HAM).withColumnRenamed("tarih", "ham_tarih")       # tarih=…/ dizininden bölüm sütunu
# Günleri dosyaları okumadan, yalnızca S3'teki dizin adlarından çıkar (tek LIST isteği)
_yol = spark._jvm.org.apache.hadoop.fs.Path(HAM)
_fs = _yol.getFileSystem(spark._jsc.hadoopConfiguration())
gunler = sorted(s.getPath().getName().split("=", 1)[1] for s in _fs.listStatus(_yol)
                if s.getPath().getName().startswith("tarih="))
if a.ilk:
    secili = gunler[:a.ilk]
elif a.gun:
    secili = [d for d in gunler if d == a.gun]
    if not secili:
        raise SystemExit(f"❌ {a.gun} için ham veri yok. Var olan günler: {gunler}")
else:
    secili = gunler
ham = ham.filter(F.col("ham_tarih").cast("string").isin(secili))          # bölüm budama: diğer günler okunmaz
print(f"işlenecek günler: {secili[0]} … {secili[-1]} ({len(secili)} gün)")

# ── 2. Tekrar ayıklama + ayrıştırma + kirli kayıt kararı ─────────────────
# Üretici aynı olayı aynı satır olarak ikinci kez yazar: birebir aynı satır = aynı olay.
tekil = ham.dropDuplicates(["value"])
olaylar = ayristir(tekil).persist(StorageLevel.MEMORY_AND_DISK)

say = olaylar.agg(F.count("*").alias("tekil"),
                  F.sum(F.col("karantina").cast("int")).alias("karantina"),
                  F.sum((F.col("kusur") != "").cast("int")).alias("kusurlu")).first()
toplam_satir = ham.count()
tekrar = toplam_satir - say["tekil"]
print(f"ham satır {toplam_satir:,} · tekrar {tekrar:,} · kusurlu {say['kusurlu']:,} · karantina {say['karantina']:,}")
if not a.gun:   # tam yüklemede kirli veri sayımlarını kaydet (Z10)
    kaydet("Z10", "ham satır sayısı", toplam_satir, "satır", kosul=KOSUL)
    kaydet("Z10", "birebir tekrar eden satır", tekrar, "satır", kosul=KOSUL)
    kaydet("Z10", "tekrar oranı", 100 * tekrar / toplam_satir, "%", kosul=KOSUL)
    kaydet("Z10", "kusurlu kayıt (eksik ya da boş alan)", say["kusurlu"], "kayıt", kosul=KOSUL)
    kaydet("Z10", "karantinaya alınan kayıt", say["karantina"], "kayıt", kosul=KOSUL)
    for satir in (olaylar.filter(F.col("kusur") != "")
                         .select(F.explode(F.split("kusur", ",")).alias("k")).groupBy("k").count()
                         .orderBy("k").collect()):
        kaydet("Z10", f"kusur {satir['k']}", satir["count"], "kayıt", kosul=KOSUL)

# ── 3. Karantina: kirli kayıt ham satırıyla ve nedeniyle saklanır (silinmez, düzeltilebilir) ──
(olaylar.filter("karantina")
        .select(F.col("ham_tarih").alias("tarih"), "kusur", "value")
        .write.format("delta").mode("overwrite" if not a.gun else "append")
        .option("overwriteSchema", "true").save(KARANTINA))

# ── 4. Temiz olaylar → türet + maskele → Parquet + Delta ─────────────────
temiz = zenginlestir_ve_maskele(olaylar.filter(~F.col("karantina")).drop("karantina", "value", "ham_tarih"))
# Küçük dosya önlemi (Z4): yazmadan önce tarihe göre yeniden dağıt → her gün klasöründe tek dosya.
# Bu olmadan 8 shuffle bölümünün her biri her güne bir dosya yazar (8 × gün sayısı küçük dosya).
temiz = temiz.repartition("tarih")

t1 = time.time()
yazici = temiz.write.mode("overwrite").partitionBy("tarih")
if a.gun:
    yazici.parquet(PARQUET)            # dinamik bölüm üzerine yazma: yalnızca o günün klasörü değişir
else:
    yazici.option("partitionOverwriteMode", "static").parquet(PARQUET)
parquet_sure = sure(t1)
print(f"Parquet yazıldı: {PARQUET} ({parquet_sure} s)")

t1 = time.time()
silver = spark.read.parquet(PARQUET)
if a.gun:
    (silver.filter(F.col("tarih") == a.gun).write.format("delta").mode("overwrite")
           .option("replaceWhere", f"tarih = '{a.gun}'").save(DELTA))
else:
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("tarih").save(DELTA)
delta_sure = sure(t1)
olaylar.unpersist()
if not a.gun:
    kaydet("Z5", "temizle + maskele + Parquet yaz süresi", parquet_sure, "s", kosul=KOSUL)
    kaydet("Z7", "Parquet → Delta yazma süresi", delta_sure, "s", kosul=KOSUL)
    kaydet("Z10", "temiz olay sayısı", silver.count(), "olay", kosul=KOSUL)

# ── 5. Toplulaştırmalar (Delta tablosunun tamamı üzerinden) ──────────────
olay = spark.read.format("delta").load(DELTA)
boyut = boyut_ip(spark, BOYUT_IP)

# T1 — saat × gün deseni
saatlik = (olay.groupBy("tarih", "saat_tr")
               .agg(F.count("*").alias("istek"), F.sum("hata_5xx").alias("hata_5xx"),
                    F.sum((F.col("durum_sinifi") == "4xx").cast("int")).alias("hata_4xx"),
                    F.percentile_approx("sure_ms", 0.95).alias("p95_ms"))
               .withColumn("oran_5xx", F.col("hata_5xx") / F.col("istek")))
saatlik.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(SAATLIK)

# T2a — rota sıralaması: hata ve gecikme
rota_df = (olay.groupBy("rota")
               .agg(F.count("*").alias("istek"), F.sum("hata_5xx").alias("hata_5xx"),
                    F.percentile_approx("sure_ms", 0.5).alias("p50_ms"),
                    F.percentile_approx("sure_ms", 0.95).alias("p95_ms"),
                    F.percentile_approx("sure_ms", 0.99).alias("p99_ms"),
                    F.avg(F.col("bot").cast("int")).alias("bot_orani"))
               .withColumn("oran_5xx", F.col("hata_5xx") / F.col("istek")))
rota_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(ROTA)

# T2b — trafik kaynağı: boyut tablosuyla join (küçük tablo → broadcast; explain'de görülür)
kaynak_df = (olay.join(boyut, "ip_takma", "left")
                 .withColumn("kurum_turu", F.coalesce("kurum_turu", F.lit("bilinmiyor")))
                 .groupBy("kurum_turu", "bot")
                 .agg(F.count("*").alias("istek"), F.sum("hata_5xx").alias("hata_5xx"),
                      F.countDistinct("ip_takma").alias("farkli_ip")))
kaynak_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(KAYNAK)

# Uyarı eşiği için: 5 dakikalık, 1 dakika kayan pencerelerde 5xx oranı (akıştaki A1 ile aynı pencere)
pencere = (olay.groupBy(F.window("olay_zamani", "5 minutes", "1 minute"))
               .agg(F.count("*").alias("istek"), F.sum("hata_5xx").alias("hata_5xx"))
               .select(F.col("window.start").alias("pencere_bas"), "istek", "hata_5xx",
                       (F.col("hata_5xx") / F.col("istek")).alias("oran_5xx")))
pencere.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(PENCERE5)
print("toplulaştırmalar yazıldı")

# ── 6. Planı oku: T2'nin join'li sorgusu (Adım 8 / Z5) ────────────────────
# "Son 7 günde 5xx hatalarını rota ve kurum türüne göre say, çoktan aza sırala"
son = olay.agg(F.max("tarih")).first()[0]
sorgu = (spark.read.parquet(PARQUET)
              .filter((F.col("tarih") > F.date_sub(F.lit(son), 7)) & (F.col("durum") >= 500))
              .join(boyut, "ip_takma", "left")
              .groupBy("rota", "kurum_turu").agg(F.count("*").alias("hata"))
              .orderBy(F.desc("hata")))
if not a.gun:
    import io, contextlib
    tampon = io.StringIO()
    with contextlib.redirect_stdout(tampon):
        sorgu.explain(mode="formatted")
    with open("/kit/kanit/explain-1.txt", "w", encoding="utf-8") as f:
        f.write("# Sorgu: son 7 günde 5xx hatalarını rota × kurum türüne göre say, çoktan aza sırala\n")
        f.write("# Kaynak: is/toplu_is.py §6 · spark.sql.shuffle.partitions=8 · AQE açık (varsayılan)\n\n")
        f.write(tampon.getvalue())
    print("explain → kanit/explain-1.txt")
t1 = time.time()
sorgu.show(10, truncate=False)
print(f"sorgu süresi {sure(t1)} s")

# ── 7a. Küçültülmüş sonuçlar → analiz/veri/*.csv (grafikler Python'da çizilir; Z10) ──
import csv
os.makedirs("/kit/analiz/veri", exist_ok=True)
for ad, yol in [("saatlik", SAATLIK), ("rota", ROTA), ("kaynak", KAYNAK), ("pencere_5dk", PENCERE5)]:
    satirlar = spark.read.format("delta").load(yol).collect()
    with open(f"/kit/analiz/veri/{ad}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(satirlar[0].__fields__)
        w.writerows([list(r) for r in satirlar])
    print(f"analiz/veri/{ad}.csv ({len(satirlar)} satır)")

# ── 7b. Servis deposuna (MongoDB) küçük sonuçları yaz (Z6) ───────────────
if not a.mongo_yok:
    try:
        from hat.servis import mongo, mongo_upsert
        db = mongo()
        s = [dict(r.asDict(), _id=f"{r['tarih']}|{r['saat_tr']:02d}", tarih=str(r["tarih"]))
             for r in spark.read.format("delta").load(SAATLIK).collect()]
        n1 = mongo_upsert("toplu_saatlik", s, db)
        r_ = [dict(r.asDict(), _id=r["rota"]) for r in spark.read.format("delta").load(ROTA).collect()]
        n2 = mongo_upsert("toplu_rota", r_, db)
        db.toplu_saatlik.create_index([("tarih", 1), ("saat_tr", 1)])
        print(f"MongoDB: toplu_saatlik {len(s)} · toplu_rota {len(r_)} belge (upsert: {n1 + n2})")
    except Exception as e:   # servis profili kapalıysa toplu hat yine tamamlanır
        print(f"⚠️  MongoDB'ye yazılamadı ({type(e).__name__}: {e}) — 'docker compose --profile servis up -d' ile açın")

print(f"✓ toplu iş bitti ({sure(t0)} s)")
if not a.gun:
    kaydet("Z5", "toplu iş toplam süre", sure(t0), "s", kosul=KOSUL)
if a.ui_bekle:
    print(f"Spark UI http://localhost:4040 — {a.ui_bekle} s açık")
    time.sleep(a.ui_bekle)
spark.stop()
