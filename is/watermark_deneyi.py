# -*- coding: utf-8 -*-
"""Z8 🔴 watermark deneyi — aynı olaylar, farklı watermark süreleri, kaç olay sayıma girmedi?

Orkestrasyon (konuyu boşaltma, üreticiyi kartın oranıyla ve --gec-orani 0.3 ile çalıştırma): deney/watermark.sh
Bu iş tek başına: konudaki BÜTÜN olayları (earliest) okur, her watermark süresi için ayrı bir sorgu çalıştırır.

  docker compose exec spark spark-submit is/watermark_deneyi.py --etiket kart --gonderilen 18000

Her sorgu: 1 dakikalık sabit pencerede olay sayısı (update kipi). Her olay tam bir pencereye düştüğü için
"sayılan" = pencerelerin son değerlerinin toplamı. "atılan" = Spark'ın numRowsDroppedByWatermark ölçüsü.
İkisi çapraz denetlenir: girdi = sayılan + atılan olmalı.

Üretici tekrar eden olayları "gönderilen" sayısına katmaz → çıktı gönderilenden fazla çıkabilir. Bu yüzden
tekrarları ayıklayan bir sorgu da (30 dk + dropDuplicatesWithinWatermark: üretimdeki ayarımız) çalışır.
"""
import argparse, json, sys, time
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F
from hat.proje import KONU, KART
from hat.olcum import kaydet
from log_ortak import ayristir, zenginlestir_ve_maskele

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", required=True, help="kart | gec03 …")
ap.add_argument("--gec-orani", type=float, required=True, help="üreticinin kullandığı geç oranı (teorik hesap için)")
ap.add_argument("--gonderilen", type=int, default=0, help="üreticinin yazdığı 'toplam N olay'")
ap.add_argument("--bitis-dosyasi", required=True,
                help="üretici bitince orkestrasyonun yazdığı dosya: içinde konudaki toplam kayıt ve gönderilen sayısı")
ap.add_argument("--watermarklar", default="2,10,20,28,30")
a = ap.parse_args()

spark = (SparkSession.builder.appName(f"watermark-{a.etiket}")
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

olay = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", KONU).option("startingOffsets", "earliest").load()
        .select(F.col("value").cast("string").alias("value"), F.col("timestamp").alias("islem_zamani")))
olay = ayristir(olay).withColumn("ozet", F.xxhash64("value")).drop("value")
olay = zenginlestir_ve_maskele(olay).filter(~F.col("karantina"))

sonuclar = {}          # sorgu → {pencere: son sayı}


def toplayici(ad):
    sonuclar[ad] = {}

    def yaz(df, _):
        for r in df.collect():
            sonuclar[ad][r["window"]["start"]] = r["n"]
    return yaz


sorgular = []
for w in [float(x) for x in a.watermarklar.split(",")]:
    ad = f"wm{w:g}dk"
    q = (olay.withWatermark("olay_zamani", f"{int(w * 60)} seconds")
             .groupBy(F.window("olay_zamani", "1 minute")).agg(F.count("*").alias("n"))
             .writeStream.outputMode("update").foreachBatch(toplayici(ad))
             .option("checkpointLocation", f"/tmp/wm-deney/{a.etiket}/{ad}")
             .trigger(processingTime="10 seconds").queryName(ad).start())     # üretimdeki tetik
    sorgular.append((ad, w, q))
ad = "wm30dk_tekrarsiz"
q = (olay.withWatermark("olay_zamani", "1800 seconds").dropDuplicatesWithinWatermark(["ozet"])
         .groupBy(F.window("olay_zamani", "1 minute")).agg(F.count("*").alias("n"))
         .writeStream.outputMode("update").foreachBatch(toplayici(ad))
         .option("checkpointLocation", f"/tmp/wm-deney/{a.etiket}/{ad}")
         .trigger(processingTime="10 seconds").queryName(ad).start())
sorgular.append((ad, 30.0, q))
print("→ deney başladı: sorgular canlı, üretici başlatılabilir", flush=True)


def okunan(q):
    son = q.lastProgress
    if not son or not son.get("sources"):
        return 0
    bitis = son["sources"][0].get("endOffset") or {}
    return sum(sum(int(v) for v in b.values()) for b in bitis.values()) if isinstance(bitis, dict) else 0


import os
bas, hedef = time.time(), None
while time.time() - bas < 3600:
    time.sleep(5)
    if hedef is None and os.path.exists(a.bitis_dosyasi):
        hedef, a.gonderilen = [int(x) for x in open(a.bitis_dosyasi).read().split()]
        print(f"→ üretici bitti: konuda {hedef} kayıt, üretici 'gönderilen' {a.gonderilen}", flush=True)
    durum = {ad: okunan(q) for ad, _, q in sorgular}
    print(f"  okunan ofsetler: {durum} / hedef {hedef}", flush=True)
    if hedef is not None and all(v >= hedef for v in durum.values()):
        time.sleep(12)         # son yığının işlenmesi
        break

gmax, gmin = KART["gec_en_fazla_dk"] * 60, 30
# Temiz olay sayısı (sorguların toplamaya giren girdisi): konuyu toplu okuyup aynı temizlikten geçirerek.
# numRowsDroppedByWatermark OLAY saymaz: toplama öncesi kısmi toplanmış satırları sayar (pencere × bölüm başına bir).
# Bu yüzden asıl kayıp ölçüsü: temiz olay − çıktıda sayılan.
ham = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092").option("subscribe", KONU)
       .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
       .select(F.col("value").cast("string").alias("value"), F.col("timestamp").alias("islem_zamani")))
temiz = zenginlestir_ve_maskele(ayristir(ham).withColumn("ozet", F.xxhash64("value")).drop("value")) \
    .filter(~F.col("karantina")).count()
print(f"→ konudaki temiz olay: {temiz}", flush=True)
satirlar = []
for ad, w, q in sorgular:
    ilerleme = q.recentProgress
    girdi = sum(p["numInputRows"] for p in ilerleme)
    atilan = sum(o.get("numRowsDroppedByWatermark", 0) for p in ilerleme for o in p.get("stateOperators", []))
    sayilan = sum(sonuclar[ad].values())
    teorik = a.gec_orani * max(0.0, (gmax - w * 60) / (gmax - gmin)) if w * 60 > gmin else a.gec_orani
    satir = {"etiket": a.etiket, "sorgu": ad, "watermark_dk": w, "girdi": girdi, "sayilan": sayilan,
             "atilan": atilan, "atilan_orani_%": round(100 * atilan / girdi, 3) if girdi else None,
             "teorik_%": round(100 * teorik, 3), "gonderilen": a.gonderilen,
             "cikti_eksi_gonderilen": sayilan - a.gonderilen if a.gonderilen else None}
    satirlar.append(satir)
    k = f"geç oranı {a.gec_orani} · watermark {w:g} dk" + (" · tekrar ayıklı" if "tekrarsiz" in ad else "")
    kaydet("Z8", f"watermark deneyi [{a.etiket}] {ad}: sayıma girmeyen", atilan, "olay",
           kosul=k + f" · girdi {girdi} · Spark numRowsDroppedByWatermark (kısmi toplanmış satır, olay değil)")
    kaydet("Z8", f"watermark deneyi [{a.etiket}] {ad}: sayıma girmeyen oranı", satir["atilan_orani_%"], "%",
           kosul=k + f" · teorik %{satir['teorik_%']}")
    kaydet("Z8", f"watermark deneyi [{a.etiket}] {ad}: çıktıdaki toplam", sayilan, "olay",
           kosul=k + f" · üreticinin gönderdiği {a.gonderilen}")
    if "tekrarsiz" not in ad:
        kaydet("Z8", f"watermark deneyi [{a.etiket}] {ad}: sayıma girmeyen olay (temiz − sayılan)", temiz - sayilan, "olay",
               kosul=k + f" · temiz olay {temiz}")
        kaydet("Z8", f"watermark deneyi [{a.etiket}] {ad}: sayıma girmeyen olay oranı", 100 * (temiz - sayilan) / temiz, "%",
               kosul=k + f" · teorik %{satir['teorik_%']}")
    q.stop()

with open(f"/kit/kanit/watermark-deneyi-{a.etiket}.json", "w", encoding="utf-8") as f:
    json.dump(satirlar, f, ensure_ascii=False, indent=1)
print(json.dumps(satirlar, ensure_ascii=False, indent=1))
spark.stop()
