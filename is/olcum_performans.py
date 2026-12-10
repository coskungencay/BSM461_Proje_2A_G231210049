# -*- coding: utf-8 -*-
"""Z5 — performans kararı, ölçümlü: join stratejisi (broadcast ↔ sort-merge) ve shuffle bölüm sayısı.

  docker compose exec spark spark-submit is/olcum_performans.py [--tekrar 3]

Sorgu (T2, explain-1.txt ile aynı): son 7 günde 5xx'i rota × kurum türüne göre say, çoktan aza sırala.
  A) broadcast hash join (Spark'ın kendi seçimi: boyut tablosu 2.000 satır < 10 MB eşiği)
  B) sort-merge join (autoBroadcastJoinThreshold = -1 ile zorlanır) — iki tarafı da shuffle eder
  C) shuffle bölüm sayısı 200 (Spark varsayılanı) ↔ 8 (bizim ayarımız)
Her biri N kez, aynı veriyle; ortalama ve tek tek süreler kanit/olcumler.csv'de. Planlar kanit/explain-2-*.txt.
"""
import argparse, contextlib, io, os, statistics, sys, time
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F
from hat.proje import PARQUET, BOYUT_IP, gizle
from hat.olcum import kaydet
from hat.spark_metrik import olc_is
from log_ortak import boyut_ip

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=5)
a = ap.parse_args()
spark = SparkSession.builder.appName("olcum-performans").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
KOSUL = f"3 M olay · local[*] {os.cpu_count()} çekirdek · AQE açık · medyan (ES/Kibana kapalı)"


def sorgu():
    """T2: son 7 günde 5xx'i rota × kurum türüne göre say (küçük join: ~100 bin satır × 2.000)."""
    olay = spark.read.parquet(PARQUET)
    son = olay.agg(F.max("tarih")).first()[0]
    return (olay.filter((F.col("tarih") > F.date_sub(F.lit(son), 7)) & (F.col("durum") >= 500))
                .join(boyut_ip(spark, BOYUT_IP), "ip_takma", "left")
                .groupBy("rota", "kurum_turu").agg(F.count("*").alias("hata"))
                .orderBy(F.desc("hata")))


def zenginlestir():
    """Toplu işin asıl join'i: 14 günün BÜTÜN olayları × boyut tablosu, kurum türü × saat toplulaştırması."""
    return (spark.read.parquet(PARQUET).join(boyut_ip(spark, BOYUT_IP), "ip_takma", "left")
                 .groupBy("kurum_turu", "saat_tr").agg(F.count("*").alias("istek"), F.sum("hata_5xx").alias("hata")))


def olc(sorgu_adi, fn, ad, ayarlar, plan_dosyasi=None):
    for k, v in ayarlar.items():
        spark.conf.set(k, v)
    if plan_dosyasi:
        tampon = io.StringIO()
        with contextlib.redirect_stdout(tampon):
            fn().explain(mode="formatted")
        with open(f"/kit/kanit/{plan_dosyasi}", "w", encoding="utf-8") as f:
            f.write(f"# {sorgu_adi} · {ad} · ayarlar: {ayarlar}\n\n{gizle(tampon.getvalue())}")   # tuz depoya girmesin
    fn().collect()                                          # ısınma
    olcumler = [olc_is(spark, lambda: fn().collect()) for _ in range(a.tekrar)]
    med = {k: statistics.median(m[k] for m in olcumler) for k in olcumler[0]}
    tek = lambda alan: [round(m[alan], 2) for m in olcumler]
    kaydet("Z5", f"{sorgu_adi} süresi · {ad}", med["sure_s"], "s", a.tekrar, KOSUL + f" · {tek('sure_s')}")
    kaydet("Z5", f"{sorgu_adi} CPU · {ad}", med["cpu_s"], "s", a.tekrar, f"yürütücü CPU toplamı · {tek('cpu_s')}")
    kaydet("Z5", f"{sorgu_adi} shuffle yazma · {ad}", med["shuffle_yaz_mb"], "MB", a.tekrar, "Spark aşama metriği shuffleWriteBytes")
    kaydet("Z5", f"{sorgu_adi} görev süresi toplamı · {ad}", med["gorev_s"], "s", a.tekrar, "executorRunTime toplamı (G/Ç dahil)")
    return med


VARSAYILAN = {"spark.sql.autoBroadcastJoinThreshold": "10485760", "spark.sql.shuffle.partitions": "8",
              "spark.sql.adaptive.coalescePartitions.enabled": "true"}
SMJ = {**VARSAYILAN, "spark.sql.autoBroadcastJoinThreshold": "-1"}
P200 = {**VARSAYILAN, "spark.sql.shuffle.partitions": "200", "spark.sql.adaptive.coalescePartitions.enabled": "false"}
for sorgu_adi, fn, ek in [("T2 sorgu", sorgu, ""), ("zenginleştirme join", zenginlestir, "-tum")]:
    bhj = olc(sorgu_adi, fn, "broadcast hash join, 8 shuffle bölümü", VARSAYILAN, f"explain-2-broadcast{ek}.txt")
    smj = olc(sorgu_adi, fn, "sort-merge join (broadcast kapalı), 8 shuffle bölümü", SMJ, f"explain-2-sortmerge{ek}.txt")
    p200 = olc(sorgu_adi, fn, "broadcast hash join, 200 shuffle bölümü (Spark varsayılanı)", P200)
    kaydet("Z5", f"{sorgu_adi}: sort-merge ÷ broadcast süre oranı", smj["sure_s"] / bhj["sure_s"], "kat", a.tekrar)
    kaydet("Z5", f"{sorgu_adi}: sort-merge ÷ broadcast CPU oranı", smj["cpu_s"] / bhj["cpu_s"], "kat", a.tekrar)
    kaydet("Z5", f"{sorgu_adi}: 200 bölüm ÷ 8 bölüm süre oranı", p200["sure_s"] / bhj["sure_s"], "kat", a.tekrar)
    kaydet("Z5", f"{sorgu_adi}: 200 bölüm ÷ 8 bölüm CPU oranı", p200["cpu_s"] / bhj["cpu_s"], "kat", a.tekrar)
spark.stop()
