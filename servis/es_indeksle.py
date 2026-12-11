# -*- coding: utf-8 -*-
"""Logları Elasticsearch'e indeksler (Z9) — iki kaynak:

  --parquet   geçmiş: s3://islenmis/log/ (toplu hattın temiz, maskeli çıktısı) → günlük indeksler
  --kafka     canlı: 'web-loglari' konusunu ayrı bir tüketici grubuyla (es-indeksleyici) okur

  docker compose exec araclar python servis/es_indeksle.py --parquet
  docker compose exec araclar python servis/es_indeksle.py --kafka [--sure 600]

Neden Spark akış işinin içinde değil de ayrı bir tüketici? Kafka'da her tüketici grubu kendi ofsetini tutar:
ES yavaşlarsa ya da düşerse yalnızca bu grubun gecikmesi artar; uyarı üreten Spark işi etkilenmez (H10).

Teslim: ofset ancak ES'e yazma başarılı olunca işlenir (en az bir kez). Belge kimliği mesajın özetidir:
aynı mesaj ikinci kez gelirse (yeniden oynatma ya da üreticinin tekrarı) aynı belgenin üzerine yazılır —
sonuç tam bir kez gibi davranır (idempotent yazma, H3).
"""
import argparse, csv, hashlib, io, json, sys, time
sys.path.insert(0, "/kit")
from elasticsearch import Elasticsearch, helpers
from hat.servis import ES_ADRES
from hat.maske import donustur, gunluk_indeks, ip_takma
from hat.proje import ip_tuz, KONU
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
g = ap.add_mutually_exclusive_group(required=True)
g.add_argument("--parquet", action="store_true")
g.add_argument("--kafka", action="store_true")
ap.add_argument("--sure", type=int, default=0, help="kafka: kaç saniye çalışsın (0: Ctrl+C)")
ap.add_argument("--grup-adi", default="es-indeksleyici")
a = ap.parse_args()

es = Elasticsearch(ES_ADRES, request_timeout=120, retry_on_timeout=True, max_retries=5)
TUZ = ip_tuz()


def boyut_tablosu():
    """ip_bilgisi.csv → {ip_takma: (ulke, kurum_turu)}: join özet üzerinden yapılır, sözlüğün anahtarı ham IP değildir."""
    import boto3
    s3 = boto3.client("s3", endpoint_url="http://s3:8333", aws_access_key_id="bsm461",
                      aws_secret_access_key="bsm461-gizli", region_name="us-east-1")
    govde = s3.get_object(Bucket="ham", Key="boyut/log/ip_bilgisi.csv")["Body"].read().decode("utf-8")
    return {ip_takma(r["ip"], TUZ): (r["ulke"], r["kurum_turu"]) for r in csv.DictReader(io.StringIO(govde))}


BOYUT = boyut_tablosu()
print(f"boyut tablosu: {len(BOYUT)} IP (özetlenmiş)")


def zenginlestir(b):
    u = BOYUT.get(b.get("ip_takma"))
    b["ulke"], b["kurum_turu"] = (u if u else ("bilinmiyor", "bilinmiyor"))
    return b


# ── Geçmiş: Parquet → ES ──────────────────────────────────────────────────
if a.parquet:
    import pyarrow.dataset as ds
    from pyarrow import fs
    s3fs = fs.S3FileSystem(endpoint_override="s3:8333", scheme="http", access_key="bsm461",
                           secret_key="bsm461-gizli", region="us-east-1")
    veri = ds.dataset("islenmis/log", filesystem=s3fs, format="parquet", partitioning="hive")
    alanlar = ["olay_zamani", "ip_maske", "ip_takma", "yontem", "yol", "rota", "durum", "durum_sinifi",
               "bayt", "sure_ms", "ajan", "bot", "saat_tr"]

    def belgeler():
        for parti in veri.to_batches(columns=alanlar, batch_size=20_000):
            for r in parti.to_pylist():
                z = r["olay_zamani"].strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
                b = {"olay_zamani": z, "ip": r["ip_maske"], "ip_takma": r["ip_takma"], "yontem": r["yontem"],
                     "yol": r["yol"], "rota": r["rota"], "durum": r["durum"], "durum_sinifi": r["durum_sinifi"],
                     "bayt": r["bayt"], "sure_ms": r["sure_ms"], "ajan": r["ajan"], "bot": r["bot"],
                     "saat_tr": r["saat_tr"]}
                # Parquet'te mesaj yok: kimlik, olayın bütün alanlarının özetidir (yeniden çalıştırma idempotent)
                _id = hashlib.sha1(json.dumps(b, sort_keys=True, default=str).encode()).hexdigest()[:20]
                yield {"_index": gunluk_indeks(z), "_id": _id, "_source": zenginlestir(b)}

    t0 = time.time()
    basarili, hata = 0, 0
    for ok, bilgi in helpers.parallel_bulk(es, belgeler(), thread_count=4, chunk_size=5000, raise_on_error=False):
        basarili += ok
        hata += (not ok)
    sure = time.time() - t0
    es.indices.refresh(index="web-loglari-*")
    say = es.count(index="web-loglari-*")["count"]
    print(f"✓ {basarili:,} belge indekslendi, {hata} hata · {sure:.1f} s · indekslerde {say:,} belge")
    kaydet("Z9", "Parquet → ES geçmiş indeksleme süresi", sure, "s", kosul=f"{basarili} belge · 4 iş parçacığı · 5000'lik bulk")
    kaydet("Z9", "ES indeksleme hızı", basarili / sure, "belge/s", kosul="tek düğüm ES 8.15, 768 MB yığın")
    kaydet("Z9", "ES'teki log belgesi", say, "belge")
    boyut_b = sum(i["store.size"] and int(i["store.size"]) or 0 for i in
                  es.cat.indices(index="web-loglari-*", format="json", bytes="b"))
    kaydet("Z9", "ES web-loglari-* toplam boyut", boyut_b / 1e6, "MB")

# ── Canlı: Kafka → ES ─────────────────────────────────────────────────────
if a.kafka:
    from confluent_kafka import Consumer, KafkaException
    c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": a.grup_adi, "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    c.subscribe([KONU])
    bas, toplam, karantina = time.time(), 0, 0
    print(f"→ Kafka '{KONU}' → ES (grup {a.grup_adi}) · Ctrl+C ile dur")
    try:
        while not a.sure or time.time() - bas < a.sure:
            mesajlar = c.consume(num_messages=2000, timeout=1.0)
            if not mesajlar:
                continue
            islemler = []
            for m in mesajlar:
                if m.error():
                    continue
                ham = m.value()
                b = donustur(json.loads(ham), TUZ)
                if b is None:
                    karantina += 1
                    continue
                islemler.append({"_index": gunluk_indeks(b["olay_zamani"]),
                                 "_id": hashlib.sha1(ham).hexdigest()[:20], "_source": zenginlestir(b)})
            for deneme in range(1, 1000):         # ES düşükse bekle, ofseti işleme (kayıp yok)
                try:
                    helpers.bulk(es, islemler)
                    break
                except Exception as e:
                    print(f"  ⚠️ ES yazılamadı ({type(e).__name__}); {min(30, 2 ** deneme)} s sonra yeniden — ofset işlenmedi",
                          flush=True)
                    time.sleep(min(30, 2 ** deneme))
            # Ofset ancak yazma başarılıysa işlenir. Commit geçici bir hatayla düşerse (ör. Kafka koordinatörü
            # yükleniyor: COORDINATOR_LOAD_IN_PROGRESS) süreç ölmez: sonraki commit bu ofsetleri de kapsar,
            # arada yeniden gelen mesaj aynı _id ile aynı belgeye yazılır (kayıp da çift de yok).
            try:
                c.commit(asynchronous=False)
            except KafkaException as e:
                print(f"  ⚠️ ofset işlenemedi ({e.args[0].name()}); sonraki yığında yeniden", flush=True)
            toplam += len(islemler)
            if toplam % 10_000 < len(islemler):
                print(f"  {toplam:,} belge · karantina {karantina}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        c.close()
        print(f"✓ {toplam:,} belge indekslendi · {karantina} karantina kaydı atlandı")
