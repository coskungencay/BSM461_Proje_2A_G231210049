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
from log_ortak import SEMA

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=3)
a = ap.parse_args()
spark = SparkSession.builder.appName("olcum-bicim").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()
KOSUL = f"3 M olay / 14 gün · local[*] {os.cpu_count()} çekirdek · {a.tekrar} tekrarın ortalaması"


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
    return statistics.mean(sureler), sureler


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

# ── 2. Aynı sorgu, iki biçim ──────────────────────────────────────────────
def json_sorgu():
    (spark.read.schema(SEMA).json(HAM).filter(F.col("durum") >= 500)
          .groupBy("yol").count().collect())


def parquet_sorgu():
    (spark.read.parquet(PARQUET).filter(F.col("durum") >= 500)
          .groupBy("yol").count().collect())


json_sorgu(); parquet_sorgu()                      # ısınma: JVM/sınıf yükleme ilk ölçümü bozmasın
ort_j, s_j = zamanla(json_sorgu)
ort_p, s_p = zamanla(parquet_sorgu)
kaydet("Z2", "sorgu süresi JSON (5xx'i yola göre say)", ort_j, "s", a.tekrar, KOSUL + f" · tek tek {[round(x,2) for x in s_j]}")
kaydet("Z2", "sorgu süresi Parquet (aynı sorgu)", ort_p, "s", a.tekrar, KOSUL + f" · tek tek {[round(x,2) for x in s_p]}")
kaydet("Z2", "Parquet hızlanması", ort_j / ort_p, "kat", a.tekrar)

# ── 3. Kodekler ───────────────────────────────────────────────────────────
kaynak = spark.read.parquet(PARQUET)
for kodek in ["snappy", "zstd", "gzip"]:
    hedef = f"s3a://islenmis/_deney_kodek/{kodek}/"
    sil(hedef)
    t = time.time()
    kaynak.repartition("tarih").write.option("compression", kodek).partitionBy("tarih").parquet(hedef)
    yazma = time.time() - t
    b, n = ozet(hedef)

    def oku():
        (spark.read.parquet(hedef).groupBy("rota")
              .agg(F.count("*"), F.avg("sure_ms"), F.sum("hata_5xx")).collect())
    oku()
    ort, s = zamanla(oku)
    kaydet("Z2", f"Parquet boyutu · {kodek}", b / 1e6, "MB", kosul=f"{n} dosya")
    kaydet("Z2", f"Parquet yazma süresi · {kodek}", yazma, "s", 1)
    kaydet("Z2", f"Parquet okuma+toplama süresi · {kodek}", ort, "s", a.tekrar, KOSUL + f" · {[round(x,2) for x in s]}")
    sil(hedef)

# ── 4. Küçük dosya problemi ───────────────────────────────────────────────
hedef = "s3a://islenmis/_deney_kucuk_dosya/"
sil(hedef)
# kit iskeletindeki gibi: yeniden dağıtmadan tarihe göre bölümle (shuffle sonrası 8 bölüm × 14 gün)
(kaynak.select("*").dropDuplicates(["olay_zamani", "ip_takma", "yol", "sure_ms"])
       .write.partitionBy("tarih").parquet(hedef))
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
