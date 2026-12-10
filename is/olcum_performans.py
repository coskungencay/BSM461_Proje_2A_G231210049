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
from hat.proje import PARQUET, BOYUT_IP
from hat.olcum import kaydet
from log_ortak import boyut_ip

ap = argparse.ArgumentParser()
ap.add_argument("--tekrar", type=int, default=3)
a = ap.parse_args()
spark = SparkSession.builder.appName("olcum-performans").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
KOSUL = f"3 M olay · local[*] {os.cpu_count()} çekirdek · AQE açık"


def sorgu():
    olay = spark.read.parquet(PARQUET)
    son = olay.agg(F.max("tarih")).first()[0]
    return (olay.filter((F.col("tarih") > F.date_sub(F.lit(son), 7)) & (F.col("durum") >= 500))
                .join(boyut_ip(spark, BOYUT_IP), "ip_takma", "left")
                .groupBy("rota", "kurum_turu").agg(F.count("*").alias("hata"))
                .orderBy(F.desc("hata")))


def olc(ad, ayarlar, plan_dosyasi=None):
    for k, v in ayarlar.items():
        spark.conf.set(k, v)
    if plan_dosyasi:
        tampon = io.StringIO()
        with contextlib.redirect_stdout(tampon):
            sorgu().explain(mode="formatted")
        with open(f"/kit/kanit/{plan_dosyasi}", "w", encoding="utf-8") as f:
            f.write(f"# {ad} · ayarlar: {ayarlar}\n\n{tampon.getvalue()}")
    sorgu().collect()                                       # ısınma
    sureler = []
    for _ in range(a.tekrar):
        t = time.time()
        sorgu().collect()
        sureler.append(time.time() - t)
    ort = statistics.mean(sureler)
    kaydet("Z5", f"T2 sorgu süresi · {ad}", ort, "s", a.tekrar, KOSUL + f" · {[round(x, 2) for x in sureler]}")
    return ort


VARSAYILAN = {"spark.sql.autoBroadcastJoinThreshold": "10485760", "spark.sql.shuffle.partitions": "8"}
bhj = olc("broadcast hash join, 8 shuffle bölümü", VARSAYILAN, "explain-2-broadcast.txt")
smj = olc("sort-merge join (broadcast kapalı), 8 shuffle bölümü",
          {**VARSAYILAN, "spark.sql.autoBroadcastJoinThreshold": "-1"}, "explain-2-sortmerge.txt")
p200 = olc("broadcast hash join, 200 shuffle bölümü (Spark varsayılanı)",
           {**VARSAYILAN, "spark.sql.shuffle.partitions": "200", "spark.sql.adaptive.coalescePartitions.enabled": "false"})
kaydet("Z5", "sort-merge ÷ broadcast süre oranı", smj / bhj, "kat", a.tekrar)
kaydet("Z5", "200 bölüm ÷ 8 bölüm süre oranı", p200 / bhj, "kat", a.tekrar)
spark.stop()
