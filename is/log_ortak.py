# -*- coding: utf-8 -*-
"""Toplu ve akış işlerinin paylaştığı Spark dönüşümleri — iki hat aynı kuralla temizler ve maskeler.

Bir kural iki yerde ayrı yazılırsa bir gün ayrışır; toplu ve akış sonuçları karşılaştırılamaz olur.
"""
import sys
sys.path.insert(0, "/kit")
from pyspark.sql import functions as F, types as T
from hat.proje import ip_tuz

SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("ip", T.StringType()),
    T.StructField("yontem", T.StringType()),
    T.StructField("yol", T.StringType()),
    T.StructField("durum", T.IntegerType()),
    T.StructField("bayt", T.LongType()),
    T.StructField("sure_ms", T.DoubleType()),
    T.StructField("ajan", T.StringType()),
])
ALANLAR = [f.name for f in SEMA.fields]

# Kirli veri kararı (Z10) — alan alan:
#   olay_zamani, durum, yol, sure_ms eksik/boş → KARANTİNA: soruların ana ölçüleri; tahmin etmek bulgu uydurmak olur
#   ip, yontem, ajan, bayt eksik/boş          → TUT ve işaretle: trafik sayımına girer, ilgili orandan dışlanır
KARANTINA_ALANLARI = ["olay_zamani", "durum", "yol", "sure_ms"]


def ayristir(df_metin):
    """'value' sütununda JSON satırı olan tabloyu ayrıştırır; her satır için kusur listesini çıkarır.

    Eksik alan (anahtar hiç yok) ile boş değer ("alan": null) ayrı sayılır: from_json ikisini de null yapar,
    bu yüzden ayrımı ham metinden yaparız. Üretici json.dumps varsayılanıyla yazar: '"alan": null'.
    """
    o = F.from_json(F.col("value"), SEMA)
    df = df_metin.withColumn("o", o)
    kusurlar = []
    for a in ALANLAR:
        if a == "olay_zamani":
            kosul_eksik = ~F.col("value").contains(f'"{a}":') | F.col("o.olay_zamani").isNull()
            kusurlar.append(F.when(kosul_eksik, F.lit(f"eksik:{a}")))
            continue
        kusurlar.append(F.when(F.col("value").contains(f'"{a}": null'), F.lit(f"bos:{a}"))
                         .when(~F.col("value").contains(f'"{a}":'), F.lit(f"eksik:{a}")))
    df = df.withColumn("kusur", F.concat_ws(",", *kusurlar))
    karantina = F.lit(False)
    for a in KARANTINA_ALANLARI:
        karantina = karantina | F.col(f"o.{a}").isNull()
    return (df.withColumn("karantina", karantina)
              .select("o.*", "kusur", "karantina", *[c for c in df_metin.columns if c != "value"], "value"))


def rota(yol_sutunu):
    """/urun/123 → /urun/:id · /api/stok/45 → /api/stok/:id — kardinaliteyi düşürür (500 ürün → 1 rota)."""
    return F.regexp_replace(yol_sutunu, r"/[0-9]+(/|$)", "/:id$1")


def zenginlestir_ve_maskele(df):
    """Türetilmiş alanlar + KVKK maskeleme. Ham IP bu fonksiyondan sonra tabloda kalmaz."""
    tuz = ip_tuz()
    return (df
            .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .withColumn("tarih", F.to_date("olay_zamani"))
            .withColumn("saat_tr", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
            .withColumn("rota", rota(F.col("yol")))
            .withColumn("durum_sinifi", F.concat((F.col("durum") / 100).cast("int").cast("string"), F.lit("xx")))
            .withColumn("hata_5xx", (F.col("durum") >= 500).cast("int"))
            .withColumn("yontem", F.coalesce("yontem", F.lit("(bilinmiyor)")))
            .withColumn("bot", F.when(F.col("ajan").isNull(), F.lit(None).cast("boolean"))
                                .otherwise(F.lower("ajan").rlike("bot|curl|spider|crawl")))
            .withColumn("ajan", F.coalesce("ajan", F.lit("(bilinmiyor)")))
            # KVKK: /24 maskesi (son oktet 0) + tuzlu özet (kişi başına sayım için, geri çevrilemez)
            .withColumn("ip_maske", F.regexp_replace("ip", r"\.[0-9]+$", ".0"))
            .withColumn("ip_takma", F.substring(F.sha2(F.concat(F.lit(tuz), F.col("ip")), 256), 1, 16))
            .drop("ip"))


def boyut_ip(spark, yol):
    """ip_bilgisi.csv → IP yerine aynı tuzlu özet: boyut tablosu da ham IP taşımaz, join özet üzerinden olur."""
    tuz = ip_tuz()
    return (spark.read.option("header", True).schema("ip STRING, ulke STRING, kurum_turu STRING").csv(yol)
                 .withColumn("ip_takma", F.substring(F.sha2(F.concat(F.lit(tuz), F.col("ip")), 256), 1, 16))
                 .select("ip_takma", "ulke", "kurum_turu"))
