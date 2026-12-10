# -*- coding: utf-8 -*-
"""Z2 (dosya biçimi) ve Z4 (nesne deposu, küçük dosya) ölçümleri.

  docker compose exec spark spark-submit is/olcum_bicim.py [--tekrar 3]

Ölçer ve kanit/olcumler.csv'ye yazar:
  1. JSON (ham) ile Parquet'in (işlenmiş) toplam boyutu ve dosya sayısı; olay başına bayt (Z1 hesabı için)
  2. Aynı sorgunun iki biçimdeki süresi ("5xx veren istekleri yola göre say"), N tekrar
  3. snappy / zstd / gzip ile Parquet boyutu, yazma ve okuma süresi, N tekrar
  4. Küçük dosya problemi: yeniden dağıtmadan (kit iskeletinin yaptığı gibi) yazınca kaç dosya oluşuyor
Deney klasörleri ölçümden sonra silinir (disk).
"""
import argparse, os, statistics, sys, time
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F
from hat.proje import HAM, PARQUET
from hat.olcum import kaydet
from hat.spark_metrik import olc_is
from log_ortak import SEMA

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=5)
a = ap.parse_args()
spark = SparkSession.builder.appName("olcum-bicim").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()
KOSUL = f"3 M olay / 14 gün · local[*] {os.cpu_count()} çekirdek · {a.tekrar} tekrarın medyanı (ES/Kibana kapalı)"


def ozet(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    it = fs.listFiles(p, True)
    boyut = sayi = 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().getName()
        if ad.endswith((".parquet", ".jsonl", ".json")):
            boyut += f.getLen()
            sayi += 1
    return boyut, sayi


def sil(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    p.getFileSystem(hconf).delete(p, True)


def zamanla(fn, n=a.tekrar):
    sureler = []
    for _ in range(n):
        t = time.time()
        fn()
        sureler.append(time.time() - t)
    return statistics.median(sureler), sureler   # medyan: tek tük S3 duraksaması sonucu sürüklemesin


# ── 1. Boyutlar ───────────────────────────────────────────────────────────
json_b, json_n = ozet(HAM)
pq_b, pq_n = ozet(PARQUET)
satir = spark.read.text(HAM).count()
kaydet("Z2", "ham JSON toplam boyut", json_b / 1e6, "MB", kosul=f"{json_n} dosya")
kaydet("Z2", "Parquet (zstd, temiz+maskeli) toplam boyut", pq_b / 1e6, "MB", kosul=f"{pq_n} dosya")
kaydet("Z2", "JSON ÷ Parquet boyut oranı", json_b / pq_b, "kat")
kaydet("Z1", "olay başına ortalama ham JSON boyutu", json_b / satir, "bayt/olay", kosul=f"{satir} satır")
kaydet("Z4", "Parquet dosya sayısı (repartition(tarih) ile)", pq_n, "dosya")
kaydet("Z4", "Parquet ortalama dosya boyutu", pq_b / pq_n / 1e6, "MB")

# 1b. Elma ile elma: aynı ham alanlar (temizlemesiz, maskesiz, ek sütunsuz) JSON → Parquet zstd
hedef = "s3a://islenmis/_deney_ayni_icerik/"
sil(hedef)
spark.read.schema(SEMA).json(HAM).write.mode("overwrite").option("compression", "zstd").parquet(hedef)
ai_b, ai_n = ozet(hedef)
kaydet("Z2", "Parquet (aynı ham alanlar, zstd) toplam boyut", ai_b / 1e6, "MB", kosul=f"{ai_n} dosya · temizleme/maske yok")
kaydet("Z2", "JSON ÷ Parquet boyut oranı (aynı içerik)", json_b / ai_b, "kat")
sil(hedef)

# ── 2. Aynı sorgu, iki biçim ──────────────────────────────────────────────
def json_sorgu():
    (spark.read.schema(SEMA).json(HAM).filter(F.col("durum") >= 500)
          .groupBy("yol").count().collect())


def parquet_sorgu():
    (spark.read.parquet(PARQUET).filter(F.col("durum") >= 500)
          .groupBy("yol").count().collect())


json_sorgu(); parquet_sorgu()                      # ısınma: JVM/sınıf yükleme ilk ölçümü bozmasın


def tekrarla(fn, n=a.tekrar):
    """n kez çalıştır; her biri için duvar saati + Spark aşama metrikleri (hat/spark_metrik.py). Medyan döner."""
    olc = [olc_is(spark, fn) for _ in range(n)]
    med = {k: statistics.median(m[k] for m in olc) for k in olc[0]}
    return med, olc


def liste(olc, alan, nd=2):
    return [round(m[alan], nd) for m in olc]


mj, oj = tekrarla(json_sorgu)
mp, op = tekrarla(parquet_sorgu)
kaydet("Z2", "sorgu süresi JSON (5xx'i yola göre say)", mj["sure_s"], "s", a.tekrar, KOSUL + f" · tek tek {liste(oj, 'sure_s')}")
kaydet("Z2", "sorgu süresi Parquet (aynı sorgu)", mp["sure_s"], "s", a.tekrar, KOSUL + f" · tek tek {liste(op, 'sure_s')}")
kaydet("Z2", "Parquet hızlanması", mj["sure_s"] / mp["sure_s"], "kat", a.tekrar, "duvar saati medyanları oranı")
kaydet("Z2", "sorguda okunan bayt · JSON", mj["girdi_mb"], "MB", a.tekrar, "Spark aşama metriği inputBytes")
kaydet("Z2", "sorguda okunan bayt · Parquet", mp["girdi_mb"], "MB", a.tekrar, "yalnızca durum ve yol sütunları (projection)")
kaydet("Z2", "okunan bayt oranı JSON ÷ Parquet", mj["girdi_mb"] / mp["girdi_mb"], "kat", a.tekrar)
kaydet("Z2", "sorgu CPU süresi · JSON", mj["cpu_s"], "s", a.tekrar, f"yürütücü CPU toplamı · {liste(oj, 'cpu_s')}")
kaydet("Z2", "sorgu CPU süresi · Parquet", mp["cpu_s"], "s", a.tekrar, f"yürütücü CPU toplamı · {liste(op, 'cpu_s')}")
kaydet("Z2", "CPU oranı JSON ÷ Parquet", mj["cpu_s"] / mp["cpu_s"], "kat", a.tekrar)

# ── 3. Kodekler ───────────────────────────────────────────────────────────
# Kaynak bellekte (cache) ve bir ısınma yazması atılır: ilk kodek S3'ten soğuk okumanın ve JVM ısınmasının
# bedelini tek başına ödemesin (ilk denemede sıra etkisi görüldü: ilk ölçülen kodek ~5 kat yavaş çıktı).
kaynak = spark.read.parquet(PARQUET).repartition("tarih").cache()
kaynak.count()
isinma = "s3a://islenmis/_deney_kodek/isinma/"
kaynak.write.mode("overwrite").option("compression", "snappy").partitionBy("tarih").parquet(isinma)
sil(isinma)
KOSU = int(time.time())                            # her koşu kendi klasörüne: SeaweedFS'te silinmeyen artık çakışmasın
for kodek in ["snappy", "zstd", "gzip"]:
    sayac = iter(range(a.tekrar))

    def yaz():                                     # her tekrar ayrı klasöre: silme/yeniden yazma yarışı olmasın
        kaynak.write.option("compression", kodek).partitionBy("tarih").parquet(
            f"s3a://islenmis/_deney_kodek/{KOSU}/{kodek}/t{next(sayac)}/")
    my, oy = tekrarla(yaz)
    hedef = f"s3a://islenmis/_deney_kodek/{KOSU}/{kodek}/t{a.tekrar - 1}/"
    b, n = ozet(hedef)

    def oku():
        (spark.read.parquet(hedef).groupBy("rota")
              .agg(F.count("*"), F.avg("sure_ms"), F.sum("hata_5xx")).collect())
    oku()
    mo, oo = tekrarla(oku)
    kaydet("Z2", f"Parquet boyutu · {kodek}", b / 1e6, "MB", kosul=f"{n} dosya")
    kaydet("Z2", f"Parquet yazma süresi · {kodek}", my["sure_s"], "s", a.tekrar,
           KOSUL + f" · kaynak önbellekte, ısınmadan sonra · {liste(oy, 'sure_s')}")
    kaydet("Z2", f"Parquet yazma CPU süresi · {kodek}", my["cpu_s"], "s", a.tekrar, f"yürütücü CPU toplamı · {liste(oy, 'cpu_s')}")
    kaydet("Z2", f"Parquet okuma+toplama süresi · {kodek}", mo["sure_s"], "s", a.tekrar, KOSUL + f" · {liste(oo, 'sure_s')}")
    kaydet("Z2", f"Parquet okuma CPU süresi · {kodek}", mo["cpu_s"], "s", a.tekrar, f"yürütücü CPU toplamı · {liste(oo, 'cpu_s')}")
    sil(f"s3a://islenmis/_deney_kodek/{KOSU}/{kodek}/")   # disk: her kodekten sonra temizle
sil("s3a://islenmis/_deney_kodek/")

# ── 4. Küçük dosya problemi ───────────────────────────────────────────────
hedef = "s3a://islenmis/_deney_kucuk_dosya/"
sil(hedef)
# kit iskeletindeki gibi: yeniden dağıtmadan tarihe göre bölümle (shuffle sonrası 8 bölüm × 14 gün)
(kaynak.select("*").dropDuplicates(["olay_zamani", "ip_takma", "yol", "sure_ms"])
       .write.mode("overwrite").partitionBy("tarih").parquet(hedef))
b, n = ozet(hedef)
kaydet("Z4", "Parquet dosya sayısı (yeniden dağıtmadan)", n, "dosya", kosul="dropDuplicates sonrası 8 shuffle bölümü × 14 gün")
kaydet("Z4", "ortalama dosya boyutu (yeniden dağıtmadan)", b / n / 1e6, "MB")
t = time.time()
p = jvm.org.apache.hadoop.fs.Path(hedef)
fs = p.getFileSystem(hconf)
for _ in range(10):
    it = fs.listFiles(p, True)
    while it.hasNext():
        it.next()
kaydet("Z4", "özyinelemeli LIST süresi (yeniden dağıtmadan)", (time.time() - t) / 10 * 1000, "ms", 10, f"{n} dosya")
t = time.time()
p2 = jvm.org.apache.hadoop.fs.Path(PARQUET)
for _ in range(10):
    it = fs.listFiles(p2, True)
    while it.hasNext():
        it.next()
kaydet("Z4", "özyinelemeli LIST süresi (repartition ile)", (time.time() - t) / 10 * 1000, "ms", 10, f"{pq_n} dosya")
sil(hedef)
spark.stop()
