# -*- coding: utf-8 -*-
"""Uyarı tazeliği, OLAY BAŞINA: olayın Kafka zaman damgasından, onu işleyen A1 yığınının bitişine kadar geçen süre.

Neden MongoDB'deki gecikme_s yetmiyor: Mongo her pencerenin yalnızca SON hâlini tutar (upsert) ve geç olaylar
(%15'i 30 dk'ya kadar geç) pencereyi 30 dk boyunca günceller → son yazımların çoğu deneyin sonuna düşer, bir hız
adımına birkaç pencere kalır. Burada her olay sayılır:

  yığın i'nin ofset aralığı : (yığın i−1'in bitiş ofseti, yığın i'nin bitiş ofseti]   — kanit/akis/ilerleme{ek}.jsonl
  yığın i'nin bitişi        : progress.timestamp (yığının başı) + durationMs.triggerExecution
  olayın Kafka zamanı       : bronz tablodaki islem_zamani (Kafka kaydının zaman damgası; üretici produce() anı)
  tazelik                   : bitiş − islem_zamani   (bekleme: tetik aralığı + birikmiş iş + yığının kendi süresi)

  docker compose exec spark spark-submit is/tazelik_olcum.py                         # üretim akışı
  docker compose exec spark spark-submit is/tazelik_olcum.py --etiket k2 --adimlar kanit/kirilma-deneyi-tepe-yuk-adimlar.txt
"""
import argparse, json, statistics, sys
from datetime import datetime, timezone
sys.path.insert(0, "/kit")
from pyspark.sql import SparkSession, functions as F
from hat.proje import AKIS_BRONZ
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", default="")
ap.add_argument("--adimlar", default="", help="K2: 'hız başlangıç bitiş gönderilen' satırları (UTC)")
a = ap.parse_args()
EK = f"_{a.etiket}" if a.etiket else ""
spark = SparkSession.builder.appName("tazelik-olcum").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def zt(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")) if "+" in s or "Z" in s else \
        datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


# A1 yığınları: aynı yığın kimliği iki kez görünürse (yeniden başlatma) sonuncusu geçerli
yiginlar = {}
for s in open(f"/kit/kanit/akis/ilerleme{EK}.jsonl"):
    r = json.loads(s)
    if r["sorgu"] == f"a1{EK}":
        yiginlar[r["yigin"]] = r
aralik, onceki = [], {}
for no in sorted(yiginlar):
    r = yiginlar[no]
    son = {int(b): int(o) for b, o in next(iter(r["bitis_ofset"].values())).items()}
    bitis = zt(r["zaman"]).timestamp() + r["sure_detay"].get("triggerExecution", r["sure_ms"]) / 1000
    for b, o in son.items():
        if o > onceki.get(b, 0):
            aralik.append((no, b, onceki.get(b, 0), o, bitis))
    onceki = son
print(f"a1{EK}: {len(yiginlar)} yığın · {len(aralik)} (yığın, bölüm) ofset aralığı")
araliklar = spark.createDataFrame(aralik, "yigin int, bolum int, bas long, bit long, bitis double")
bronz = (spark.read.format("delta").load(AKIS_BRONZ + EK)
         .filter(~F.col("karantina") & ~F.col("gelecek"))
         .select("kafka_bolum", "kafka_ofset", F.col("islem_zamani").cast("double").alias("varis")))
olay = (bronz.join(F.broadcast(araliklar), (bronz.kafka_bolum == araliklar.bolum)
                   & (bronz.kafka_ofset >= araliklar.bas) & (bronz.kafka_ofset < araliklar.bit))
             .select("varis", "yigin", (F.col("bitis") - F.col("varis")).alias("tazelik"))).cache()


def ozet(df):
    r = df.agg(F.count("*").alias("n"), F.percentile_approx("tazelik", [0.5, 0.99], 100000).alias("q"),
               F.max("tazelik").alias("en"), F.avg((F.col("tazelik") > 30).cast("double")).alias("asan")).first()
    return r["n"], r["q"][0], r["q"][1], r["en"], r["asan"]


if a.adimlar:
    print(f"{'hedef':>6} {'olay':>8} {'p50':>6} {'p99':>6} {'en kötü':>8} {'>30 s':>6} {'A1 işleme (medyan)':>20}")
    for hiz, bas, bit, _ in (s.split() for s in open(f"/kit/{a.adimlar}")):
        b, e = zt(bas).timestamp(), zt(bit).timestamp()
        n, p50, p99, en, asan = ozet(olay.filter((F.col("varis") >= b) & (F.col("varis") < e)))
        islem = [r["islem_hizi"] for r in yiginlar.values() if r["girdi"] and b <= zt(r["zaman"]).timestamp() <= e]
        islem_m = statistics.median(islem) if islem else 0
        print(f"{hiz:>6} {n:>8} {p50:>6.1f} {p99:>6.1f} {en:>8.1f} {100 * asan:>5.1f}% {islem_m:>20.0f}")
        k = f"hedef {hiz} olay/s · olay başına: A1 yığınının bitişi − Kafka zaman damgası · kart sınırı 30 s"
        kaydet("Z11", f"tepe yük {hiz}/s: olay başına uyarı tazeliği p50", p50, "s", n, k)
        kaydet("Z11", f"tepe yük {hiz}/s: olay başına uyarı tazeliği p99", p99, "s", n, k)
        kaydet("Z11", f"tepe yük {hiz}/s: olay başına uyarı tazeliği en kötü", en, "s", n, k)
        kaydet("Z11", f"tepe yük {hiz}/s: 30 s'yi aşan olay oranı", 100 * asan, "%", n, k)
        kaydet("Z11", f"tepe yük {hiz}/s: A1 işleme hızı (medyan)", islem_m, "olay/s", len(islem),
               f"hedef {hiz} olay/s · Spark processedRowsPerSecond, dolu yığınlar")
else:
    n, p50, p99, en, asan = ozet(olay)
    print(f"üretim akışı: {n} olay · p50 {p50:.1f} s · p99 {p99:.1f} s · en kötü {en:.1f} s · 30 s'yi aşan %{100 * asan:.2f}")
    k = "olay başına: A1 yığınının bitişi − Kafka zaman damgası · kart sınırı 30 s"
    kaydet("Z8", "olay başına uyarı tazeliği p50 (üretim akışı)", p50, "s", n, k)
    kaydet("Z8", "olay başına uyarı tazeliği p99 (üretim akışı)", p99, "s", n, k)
    kaydet("Z8", "olay başına uyarı tazeliği en kötü (üretim akışı)", en, "s", n, k)
    kaydet("Z8", "olay başına uyarı tazeliği 30 s'yi aşan olay oranı (üretim akışı)", 100 * asan, "%", n, k)
