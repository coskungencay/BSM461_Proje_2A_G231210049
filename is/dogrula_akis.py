# -*- coding: utf-8 -*-
"""Z8 — yeniden başlatma / kırılma deneylerinden sonra: olay kayboldu mu, iki kez sayıldı mı?

  docker compose exec spark spark-submit is/dogrula_akis.py --etiket yb [--gonderilen N]

Üç denetim:
  1. Kafka ↔ bronz: konudaki kayıt sayısı = bronz tablodaki satır sayısı = farklı (bölüm, ofset) sayısı
     → eşitse hiçbir kayıt kaybolmadı ve hiçbiri iki kez yazılmadı (tam bir kez).
  2. Üretici ↔ bronz: bronzdaki farklı mesaj özeti sayısı = üreticinin "gönderilen" sayısı (tekrarlar hariç).
  3. Bronz ↔ A1 (MongoDB): her pencerenin istek sayısı, bronzdan yeniden hesaplanan sayıyla aynı mı?
     → yeniden başlatmada bir yığın iki kez işlendiyse (upsert değil de ekleme olsaydı) burada fark çıkardı.
"""
import argparse, sys
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F
from hat.proje import KONU, AKIS_BRONZ, GELECEK_TOLERANS_SN
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="")
ap.add_argument("--gonderilen", type=int, default=0)
ap.add_argument("--deney", default="yeniden başlatma")
a = ap.parse_args()
EK = f"_{a.etiket}" if a.etiket else ""
spark = SparkSession.builder.appName("dogrula-akis").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", KONU)
         .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
n_kafka = kafka.count()
bronz = spark.read.format("delta").load(AKIS_BRONZ + EK)
n_bronz = bronz.count()
n_farkli = bronz.select("kafka_bolum", "kafka_ofset").distinct().count()
n_ozet = bronz.select("ozet").distinct().count()
print(f"Kafka {n_kafka:,} · bronz {n_bronz:,} · farklı (bölüm, ofset) {n_farkli:,} · farklı mesaj {n_ozet:,}")
k = f"deney: {a.deney}"
kaydet("Z8", f"[{a.deney}] Kafka'daki kayıt", n_kafka, "kayıt", kosul=k)
kaydet("Z8", f"[{a.deney}] bronz tablodaki satır", n_bronz, "satır", kosul=k)
kaydet("Z8", f"[{a.deney}] kayıp (Kafka − farklı bölüm/ofset)", n_kafka - n_farkli, "kayıt", kosul=k)
kaydet("Z8", f"[{a.deney}] iki kez yazılan (bronz − farklı bölüm/ofset)", n_bronz - n_farkli, "satır", kosul=k)
kaydet("Z8", f"[{a.deney}] farklı mesaj (üretici tekrarı ayıklanmış)", n_ozet, "mesaj",
       kosul=k + (f" · üretici 'gönderilen' {a.gonderilen}" if a.gonderilen else ""))
if a.gonderilen:
    kaydet("Z8", f"[{a.deney}] üretici gönderilen − farklı mesaj", a.gonderilen - n_ozet, "olay", kosul=k)

try:
    from hat.servis import mongo
    a1 = {d["_id"]: d["istek"] for d in mongo()[f"alarm_5xx{EK}"].find({}, {"istek": 1})}
    yeniden = (bronz.filter(~F.col("karantina") & ~F.col("gelecek")).dropDuplicates(["ozet"])
                    .groupBy(F.window("olay_zamani", "5 minutes", "1 minute")).count()
                    .select(F.date_format("window.start", "yyyy-MM-dd'T'HH:mm").alias("_id"), "count").collect())
    yeniden = {r["_id"]: r["count"] for r in yeniden}
    ortak = set(a1) & set(yeniden)
    farkli = {p: (a1[p], yeniden[p]) for p in ortak if a1[p] != yeniden[p]}
    print(f"A1 pencereleri: MongoDB {len(a1)} · bronzdan {len(yeniden)} · ortak {len(ortak)} · farklı {len(farkli)}")
    if farkli:
        print("  farklı olanlar (ilk 5):", list(farkli.items())[:5])
    kaydet("Z8", f"[{a.deney}] A1 penceresi: MongoDB ≠ bronzdan yeniden hesap", len(farkli), "pencere",
           kosul=f"{len(ortak)} ortak pencere karşılaştırıldı")
except Exception as e:
    print(f"⚠️ A1 denetimi yapılamadı: {e}")
spark.stop()
