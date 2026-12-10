# -*- coding: utf-8 -*-
"""Z7 — tablo biçimi (Delta Lake): sürümler, zaman yolculuğu, KVKK silme, atomik yazma deneyi.

  docker compose exec spark spark-submit is/delta_deneyi.py --adim gecmis
  docker compose exec spark spark-submit is/delta_deneyi.py --adim kvkk-sil
  docker compose exec spark spark-submit is/delta_deneyi.py --adim hazirla        # atomik deney kopyaları
  docker compose exec spark spark-submit is/delta_deneyi.py --adim buyuk-yazma --hedef delta|parquet
  docker compose exec spark spark-submit is/delta_deneyi.py --adim kontrol --hedef delta|parquet
  docker compose exec spark spark-submit is/delta_deneyi.py --adim vacuum
Atomik deneyin tamamı (yazmayı yarıda öldürmek dahil): deney/atomik_yazma.sh
"""
import argparse, os, sys, time
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F
from hat.proje import DELTA, PARQUET
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--adim", required=True,
                choices=["gecmis", "kvkk-sil", "hazirla", "buyuk-yazma", "kontrol", "vacuum"])
ap.add_argument("--hedef", choices=["delta", "parquet"])
a = ap.parse_args()

spark = SparkSession.builder.appName(f"delta-{a.adim}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()
A_DELTA = "s3a://tablolar/_deney_atomik_delta"
A_PARQUET = "s3a://islenmis/_deney_atomik_parquet"
ISARET = "/kit/kanit/.yazma-basladi"


def dosyalar(yol):
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(hconf)
    if not fs.exists(p):
        return 0, False, False
    it, n, gecici = fs.listFiles(p, True), 0, False
    while it.hasNext():
        ad = it.next().getPath().toString()
        n += ad.endswith(".parquet")
        gecici = gecici or "/_temporary/" in ad
    return n, gecici, fs.exists(jvm.org.apache.hadoop.fs.Path(yol + "/_SUCCESS"))


def yaz(metin, dosya):
    with open(f"/kit/kanit/{dosya}", "a", encoding="utf-8") as f:
        f.write(metin + "\n")
    print(metin)


if a.adim == "gecmis":
    gecmis = (spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`")
                   .select("version", "timestamp", "operation", "operationParameters", "operationMetrics"))
    satirlar = gecmis.collect()
    open("/kit/kanit/delta-gecmis.txt", "w").close()
    for r in sorted(satirlar, key=lambda r: r["version"]):
        m = r["operationMetrics"] or {}
        yaz(f"sürüm {r['version']}  {r['timestamp']}  {r['operation']:<8} "
            f"parametre={dict(r['operationParameters'] or {})} "
            f"eklenen_satır={m.get('numOutputRows', '-')} silinen_satır={m.get('numDeletedRows', '-')} "
            f"eklenen_dosya={m.get('numAddedFiles', m.get('numFiles', '-'))} çıkarılan_dosya={m.get('numRemovedFiles', '-')}",
            "delta-gecmis.txt")
    yaz("\n# zaman yolculuğu (versionAsOf):", "delta-gecmis.txt")
    for r in sorted(satirlar, key=lambda r: r["version"]):
        v = r["version"]
        df = spark.read.format("delta").option("versionAsOf", v).load(DELTA)
        n = df.count()
        gun = df.select(F.countDistinct("tarih")).first()[0]
        yaz(f"  versionAsOf {v}: {n:,} satır, {gun} gün", "delta-gecmis.txt")
        kaydet("Z7", f"Delta sürüm {v} satır sayısı (zaman yolculuğu)", n, "satır", kosul=f"{gun} gün · {r['operation']}")

elif a.adim == "kvkk-sil":
    # Senaryo: bir kişi (bir IP) KVKK kapsamında verisinin silinmesini istedi. Ev kullanıcısı bir IP seçilir.
    olay = spark.read.format("delta").load(DELTA)
    hedef = (olay.groupBy("ip_takma").count().filter("count between 50 and 500")
                 .orderBy("ip_takma").first())
    ip_t, n = hedef["ip_takma"], hedef["count"]
    oncesi = spark.sql(f"DESCRIBE HISTORY delta.`{DELTA}`").agg(F.max("version")).first()[0]
    t = time.time()
    spark.sql(f"DELETE FROM delta.`{DELTA}` WHERE ip_takma = '{ip_t}'")
    kaydet("Z7", "KVKK silme (DELETE) süresi", time.time() - t, "s", kosul=f"{n} satır · ip_takma {ip_t}")
    simdi = spark.read.format("delta").load(DELTA).filter(F.col("ip_takma") == ip_t).count()
    eski = spark.read.format("delta").option("versionAsOf", oncesi).load(DELTA).filter(F.col("ip_takma") == ip_t).count()
    kaydet("Z7", "silinen kişinin satırı · güncel sürüm", simdi, "satır")
    kaydet("Z7", "silinen kişinin satırı · zaman yolculuğuyla önceki sürüm", eski, "satır",
           kosul="VACUUM yapılana kadar eski dosyalar durur — silme gerçek değil")
    with open("/kit/kanit/delta-kvkk-sil.txt", "w") as f:
        f.write(f"silme talebi: ip_takma={ip_t} ({n} satır)\nönceki sürüm {oncesi}\n"
                f"güncel sürümde: {simdi} satır\nversionAsOf {oncesi}: {eski} satır (hâlâ okunabiliyor)\n")

elif a.adim == "hazirla":
    kaynak = spark.read.parquet(PARQUET)
    kaynak.write.format("delta").mode("overwrite").save(A_DELTA)
    kaynak.write.mode("overwrite").parquet(A_PARQUET)
    for h, y in [("delta", A_DELTA), ("parquet", A_PARQUET)]:
        n = spark.read.format(h).load(y).count()
        yaz(f"hazır: {h} {y} → {n:,} satır, {dosyalar(y)[0]} parquet dosyası", "delta-atomik.txt")

elif a.adim == "buyuk-yazma":
    # Milyonlarca satırlık bir üzerine yazma: 3 M satırın 3 kopyası (9 M), 48 göreve bölünmüş → onlarca saniye sürer
    kaynak = spark.read.parquet(PARQUET)
    buyuk = (kaynak.unionByName(kaynak).unionByName(kaynak)
                   .withColumn("surum", F.lit("yeni")).repartition(48))
    yol = A_DELTA if a.hedef == "delta" else A_PARQUET
    open(ISARET, "w").write(f"{a.hedef} {time.time()}\n")
    print(f"→ yazma başladı: {a.hedef} {yol}", flush=True)
    t = time.time()
    if a.hedef == "delta":
        buyuk.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(yol)
    else:
        buyuk.write.mode("overwrite").parquet(yol)
    print(f"→ yazma bitti ({time.time() - t:.1f} s) — deney için bu satıra varılmadan öldürülmeliydi", flush=True)

elif a.adim == "kontrol":
    yol = A_DELTA if a.hedef == "delta" else A_PARQUET
    n_dosya, gecici, basari = dosyalar(yol)
    try:
        df = spark.read.format(a.hedef).load(yol)
        n = df.count()
        yeni = df.filter(F.col("surum") == "yeni").count() if "surum" in df.columns else 0
        sonuc = f"okunabildi: {n:,} satır (yarım yazmadan gelen 'yeni' satır: {yeni:,})"
    except Exception as e:
        n, sonuc = -1, f"OKUNAMADI: {type(e).__name__}: {str(e).splitlines()[0][:200]}"
    yaz(f"[{a.hedef}] yarıda kesilen yazmadan sonra → {sonuc} · klasörde {n_dosya} parquet dosyası · "
        f"_temporary {'VAR' if gecici else 'yok'} · _SUCCESS {'var' if basari else 'YOK'}", "delta-atomik.txt")
    if a.hedef == "delta":
        g = spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").select("version", "operation").collect()
        yaz(f"[delta] geçmiş: {[(r['version'], r['operation']) for r in g]} — yarım yazma commit edilmedi", "delta-atomik.txt")
    kaydet("Z7", f"yarıda kesilen yazmadan sonra okunan satır · {a.hedef}", n, "satır",
           kosul=f"hazırlıkta 3 M satır vardı · klasörde {n_dosya} dosya")

elif a.adim == "vacuum":
    # KVKK silmesinin gerçek olması için eski dosyaların silinmesi gerekir; bedeli zaman yolculuğunu kaybetmek.
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    ilk = spark.sql(f"DESCRIBE HISTORY delta.`{A_DELTA}`").agg(F.min("version")).first()[0]
    spark.sql(f"VACUUM delta.`{A_DELTA}` RETAIN 0 HOURS")
    try:
        n = spark.read.format("delta").option("versionAsOf", ilk).load(A_DELTA).count()
        sonuc = f"eski sürüm {ilk} hâlâ okunuyor: {n}"
    except Exception as e:
        sonuc = f"eski sürüm {ilk} artık okunamıyor ({type(e).__name__}) — dosyaları silindi"
    yaz(f"VACUUM RETAIN 0 HOURS sonrası: {sonuc}", "delta-atomik.txt")
spark.stop()
