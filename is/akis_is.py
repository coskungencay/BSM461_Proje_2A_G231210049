# -*- coding: utf-8 -*-
"""AKIŞ HATTI — Kafka 'web-loglari' → Spark Structured Streaming → Delta / MongoDB / Elasticsearch

Tek uygulama, üç sorgu (her birinin kendi checkpoint'i var):
  bronz  her Kafka kaydı (maskeli, kafka bölüm+ofset ile) → Delta      · tam bir kez kanıtı (Z8)
  a1     5 dk pencere / 1 dk kayma: 5xx oranı eşiği aştı mı?           → MongoDB alarm_5xx + ES log-metrik
  a2     5 dk pencere / 1 dk kayma: rota başına p95 süre (en yavaş)    → MongoDB yavas_rota + ES log-metrik

Akış soruları:
  A1 (eşik)     Son 5 dakikada 5xx oranı eşiği aştı mı?  (eşik toplu veriden ölçüldü, uyarı ≤ 30 s — kart)
  A2 (sıralama) Son 5 dakikada hangi rota en yavaş? (p95 süre)

Çalıştırma (kökte; önce üretici çalışıyor olmalı):
  docker compose exec spark spark-submit is/akis_is.py
  seçenekler: --sorgular bronz,a1,a2 · --watermark-dk 30 · --tetik-sn 10 · --etiket deney1 (ayrı checkpoint)
              --sure 600 (saniye sonra dur) · --gelecek-korumasi kapali (Z11 deneyi) · --sifirla
"""
import argparse, json, os, sys, time
from datetime import datetime, timezone
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F

from hat.proje import (KONU, AKIS_BRONZ, AKIS_CP, WATERMARK_DK, TETIK_SN, ALARM_PENCERE, ALARM_KAYMA,
                         ALARM_EN_AZ_ISTEK, GELECEK_TOLERANS_SN, ESIK_5XX, KART)
from log_ortak import ayristir, zenginlestir_ve_maskele

ap = argparse.ArgumentParser()
ap.add_argument("--sorgular", default="bronz,a1,a2")
ap.add_argument("--watermark-dk", type=float, default=WATERMARK_DK)
ap.add_argument("--tetik-sn", type=int, default=TETIK_SN)
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--max-ofset", type=int, default=300_000, help="tetik başına en çok kaç Kafka kaydı (geri basınç)")
ap.add_argument("--gelecek-korumasi", default="acik", choices=["acik", "kapali"])
ap.add_argument("--etiket", default="", help="deneyler için ayrı checkpoint / tablo eki")
ap.add_argument("--sure", type=int, default=0, help="kaç saniye sonra dursun (0: Ctrl+C'ye kadar)")
ap.add_argument("--sifirla", action="store_true", help="checkpoint ve bronz tabloyu silip baştan başla")
ap.add_argument("--kafka-sabir", type=int, default=0,
                help="Kafka'ya ulaşılamazsa ofset sorgusunu kaç kez (10 s arayla) yeniden denesin; 0: Spark varsayılanı "
                     "(3 kez, 1 s arayla — Z11 K1: ~60 s'lik kesinti işi öldürür)")
ap.add_argument("--mongo-yok", action="store_true")
ap.add_argument("--es-yok", action="store_true")
a = ap.parse_args()
SORGULAR = [s.strip() for s in a.sorgular.split(",") if s.strip()]
EK = f"_{a.etiket}" if a.etiket else ""
CP = f"{AKIS_CP}akis{EK}/"
BRONZ = f"{AKIS_BRONZ}{EK}"
ILERLEME = f"/kit/kanit/akis/ilerleme{EK}.jsonl"

spark = (SparkSession.builder.appName(f"akis-log{EK}")
         # Durum deposu: RocksDB (yığın dışı). Tekrar ayıklama durumu = hız × watermark; gerçek ölçekte
         # 12.000 olay/s × 30 dk ≈ 21,6 milyon anahtar — JVM yığınına sığmaz (rapor §8, Z11).
         .config("spark.sql.streaming.stateStore.providerClass",
                 "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
         .config("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

if a.sifirla:
    jvm = spark._jvm
    for yol in [CP, BRONZ]:
        p = jvm.org.apache.hadoop.fs.Path(yol)
        fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(p):
            fs.delete(p, True)
            print(f"silindi: {yol}")
    if not a.mongo_yok:                       # eski koşunun pencereleri kalmasın (doğrulama ve tazelik ölçümü bunları okur)
        from hat.servis import mongo
        for koleksiyon in [f"alarm_5xx{EK}", f"yavas_rota{EK}"]:
            n = mongo()[koleksiyon].delete_many({}).deleted_count
            print(f"silindi: MongoDB {koleksiyon} ({n} belge)")

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
# earliest: iş ilk kez başladığında konudaki her şeyi alır (kayıp sınırı ≤ %1 → "latest" ile başlangıçta
# gelenleri atmak kabul edilmez). Sonraki başlatmalarda bu ayar yok sayılır: checkpoint'teki ofsetten devam eder.
kaynak = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:29092")
          .option("subscribe", KONU)
          .option("startingOffsets", a.baslangic)
          .option("maxOffsetsPerTrigger", a.max_ofset)
          .option("failOnDataLoss", "true")
          .options(**({"fetchOffset.numRetries": str(a.kafka_sabir), "fetchOffset.retryIntervalMs": "10000"}
                      if a.kafka_sabir else {}))
          .load()
          .select(F.col("value").cast("string").alias("value"),
                  F.col("partition").alias("kafka_bolum"), F.col("offset").alias("kafka_ofset"),
                  F.col("timestamp").alias("islem_zamani")))                 # Kafka'ya varış anı

olay = ayristir(kaynak).withColumn("ozet", F.xxhash64("value"))            # birebir aynı mesaj = aynı özet
olay = (zenginlestir_ve_maskele(olay.drop("value"))
        .withColumn("gelecek", F.col("olay_zamani") >
                    F.col("islem_zamani") + F.expr(f"INTERVAL {GELECEK_TOLERANS_SN} SECONDS")))

baslayanlar = []

# ── 2. Bronz: her kayıt, kaybolmadan ve iki kez yazılmadan (Delta sink + checkpoint = tam bir kez) ──
if "bronz" in SORGULAR:
    bronz = (olay.select("kafka_bolum", "kafka_ofset", "islem_zamani", "olay_zamani", "tarih", "ozet",
                         "rota", "yontem", "durum", "bayt", "sure_ms", "bot", "ip_maske", "ip_takma",
                         "kusur", "karantina", "gelecek")
                 .writeStream.format("delta").outputMode("append")
                 .option("checkpointLocation", CP + "bronz")
                 .partitionBy("tarih")
                 .trigger(processingTime=f"{a.tetik_sn} seconds")
                 .queryName(f"bronz{EK}")
                 .start(BRONZ))
    baslayanlar.append(bronz)

# ── 3. Analiz akışı: karantina dışı, saat kaymasına karşı korumalı, tekrarı ayıklanmış ──
analiz = olay.filter(~F.col("karantina"))
if a.gelecek_korumasi == "acik":
    # Saati ileri giden tek bir kaynak watermark'ı ileri iter ve herkesin olaylarını "geç" sayıp attırır (Z11).
    analiz = analiz.filter(~F.col("gelecek"))
analiz = (analiz.withWatermark("olay_zamani", f"{int(a.watermark_dk * 60)} seconds")
                .dropDuplicatesWithinWatermark(["ozet"]))
pencere = F.window("olay_zamani", ALARM_PENCERE, ALARM_KAYMA)


def simdi():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def a1_yaz(df, batch_id):
    from hat.servis import mongo_upsert, es_toplu
    yazma = simdi()
    belgeler = []
    for r in df.collect():
        oran = r["hata_5xx"] / r["istek"] if r["istek"] else 0.0
        alarm = r["istek"] >= ALARM_EN_AZ_ISTEK and oran > ESIK_5XX
        b = {"_id": r["window"]["start"].strftime("%Y-%m-%dT%H:%M"),
             "pencere_bas": r["window"]["start"], "pencere_bit": r["window"]["end"],
             "istek": r["istek"], "hata_5xx": r["hata_5xx"], "oran_5xx": round(oran, 5),
             "esik": ESIK_5XX, "alarm": alarm, "son_gelis": r["son_gelis"], "yazma_zamani": yazma,
             "gecikme_s": round((yazma - r["son_gelis"]).total_seconds(), 3), "yigin": batch_id}
        belgeler.append(b)
        if alarm and (yazma - r["window"]["end"]).total_seconds() < 120:
            print(f"🚨 ALARM  {b['pencere_bas']:%H:%M}–{b['pencere_bit']:%H:%M} UTC  5xx oranı %{100*oran:.1f} "
                  f"> eşik %{100*ESIK_5XX:.1f}  ({r['hata_5xx']}/{r['istek']})", flush=True)
    if not a.mongo_yok:
        mongo_upsert(f"alarm_5xx{EK}", belgeler)
    if not a.es_yok:
        es_toplu("log-metrik", [(f"5xx|{b['_id']}{EK}", {**{k: v for k, v in b.items() if k != "_id"},
                                                           "tur": "5xx", "etiket": a.etiket}) for b in belgeler])


def a2_yaz(df, batch_id):
    from hat.servis import mongo_upsert, es_toplu
    yazma = simdi()
    belgeler = [{"_id": f"{r['window']['start']:%Y-%m-%dT%H:%M}|{r['rota']}",
                 "pencere_bas": r["window"]["start"], "pencere_bit": r["window"]["end"], "rota": r["rota"],
                 "istek": r["istek"], "p95_ms": r["p95_ms"], "ort_ms": round(r["ort_ms"], 2),
                 "son_gelis": r["son_gelis"], "yazma_zamani": yazma,
                 "gecikme_s": round((yazma - r["son_gelis"]).total_seconds(), 3), "yigin": batch_id}
                for r in df.collect()]
    if not a.mongo_yok:
        mongo_upsert(f"yavas_rota{EK}", belgeler)
    if not a.es_yok:
        es_toplu("log-metrik", [(f"rota|{b['_id']}{EK}", {**{k: v for k, v in b.items() if k != "_id"},
                                                            "tur": "rota", "etiket": a.etiket}) for b in belgeler])


# update kipi: her tetikte değişen pencerenin GÜNCEL değeri yazılır → uyarı 30 s içinde çıkar; geç gelen olay
# o pencereyi sonradan düzeltir. Watermark yalnızca pencerenin durumunun ne zaman silineceğini belirler.
if "a1" in SORGULAR:
    a1 = (analiz.groupBy(pencere)
                .agg(F.count("*").alias("istek"), F.sum("hata_5xx").alias("hata_5xx"),
                     F.max("islem_zamani").alias("son_gelis"))
                .writeStream.outputMode("update").foreachBatch(a1_yaz)
                .option("checkpointLocation", CP + "a1")
                .trigger(processingTime=f"{a.tetik_sn} seconds").queryName(f"a1{EK}").start())
    baslayanlar.append(a1)

if "a2" in SORGULAR:
    a2 = (analiz.groupBy(pencere, "rota")
                .agg(F.count("*").alias("istek"), F.percentile_approx("sure_ms", 0.95).alias("p95_ms"),
                     F.avg("sure_ms").alias("ort_ms"), F.max("islem_zamani").alias("son_gelis"))
                .writeStream.outputMode("update").foreachBatch(a2_yaz)
                .option("checkpointLocation", CP + "a2")
                .trigger(processingTime=f"{a.tetik_sn} seconds").queryName(f"a2{EK}").start())
    baslayanlar.append(a2)

print(f"→ akış başladı: {', '.join(q.name for q in baslayanlar)} · watermark {a.watermark_dk} dk · "
      f"tetik {a.tetik_sn} s · eşik %{100*ESIK_5XX:.1f} · gelecek koruması {a.gelecek_korumasi}", flush=True)

# ── 4. İlerleme kaydı: her yığının hızı, süresi, watermark'ın attığı satırlar → kanit/akis/ ──
os.makedirs(os.path.dirname(ILERLEME), exist_ok=True)
if a.sifirla and os.path.exists(ILERLEME):
    os.remove(ILERLEME)                     # baştan başlayan koşu eski koşunun yığınlarını taşımasın
gorulen, bas = set(), time.time()
try:
    while any(q.isActive for q in baslayanlar):
        time.sleep(5)
        for q in baslayanlar:
            for p in q.recentProgress:
                anahtar = (q.name, p["batchId"])
                if anahtar in gorulen:
                    continue
                gorulen.add(anahtar)
                ops = p.get("stateOperators", [])
                kayit = {"sorgu": q.name, "yigin": p["batchId"], "zaman": p["timestamp"],
                         "girdi": p["numInputRows"], "girdi_hizi": round(p.get("inputRowsPerSecond") or 0, 1),
                         "islem_hizi": round(p.get("processedRowsPerSecond") or 0, 1),
                         "sure_ms": p["durationMs"].get("triggerExecution"),
                         "sure_detay": p["durationMs"],          # addBatch, walCommit, commitOffsets, … (darboğaz analizi)
                         "watermark": p.get("eventTime", {}).get("watermark"),
                         "watermark_atilan": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),
                         "durum_satir": sum(o.get("numRowsTotal", 0) for o in ops),
                         "durum_bellek_b": sum(o.get("memoryUsedBytes", 0) for o in ops),
                         "durum_sst_b": sum((o.get("customMetrics") or {}).get("rocksdbSstFileSize", 0) for o in ops),
                         "bitis_ofset": p["sources"][0].get("endOffset") if p.get("sources") else None}
                with open(ILERLEME, "a", encoding="utf-8") as f:
                    f.write(json.dumps(kayit, ensure_ascii=False) + "\n")
                if kayit["girdi"]:
                    print(f"  [{q.name}] yığın {kayit['yigin']}: {kayit['girdi']} olay · {kayit['islem_hizi']} olay/s işlendi"
                          f" · {kayit['sure_ms']} ms · watermark {kayit['watermark']} · atılan {kayit['watermark_atilan']}",
                          flush=True)
        if a.sure and time.time() - bas > a.sure:
            print(f"→ {a.sure} s doldu, duruyor")
            break
except KeyboardInterrupt:
    pass
finally:
    for q in baslayanlar:
        if q.isActive:
            q.stop()
    for q in baslayanlar:
        if q.exception():
            print(f"❌ {q.name}: {q.exception()}")
    spark.stop()
