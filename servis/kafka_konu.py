# -*- coding: utf-8 -*-
"""Kafka konu tasarımı (Z8) — konuyu kendi bölüm sayımız ve saklama süremizle kurar; bölüm dağılımını ölçer.

  docker compose exec araclar python servis/kafka_konu.py --kur            # sil + 6 bölümle yeniden oluştur
  docker compose exec araclar python servis/kafka_konu.py --dagilim        # bölüm başına kayıt → sıcak bölüm
  docker compose exec araclar python servis/kafka_konu.py --toplam         # bütün bölümlerin son ofset toplamı

Bölüm sayısı kararı (rapor §8): tepe yük 1.500 × 8 = 12.000 olay/s. Bayt olarak küçük (~2 MB/s) — bir Kafka
bölümü bunu rahat taşır; sınırı tüketici paralelliği koyar: bir Spark görevi bir bölümü okur. Ölçtüğümüz görev
hızına göre 6 bölüm; 1, 2, 3, 6 tüketiciye eşit bölünür. Anahtar ip (kit üreticisi): aynı IP'nin istekleri sıralı
kalır ama en yoğun IP trafiğin ~%24'ü → onun bölümü sıcak. Ölçüm: --dagilim.
"""
import argparse, sys, time
sys.path.insert(0, "/kit")
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Consumer, TopicPartition
from hat.proje import KONU
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--kur", action="store_true")
ap.add_argument("--dagilim", action="store_true")
ap.add_argument("--toplam", action="store_true")
ap.add_argument("--bolum", type=int, default=6)
ap.add_argument("--saklama-saat", type=int, default=72, help="Kafka saklama: yeniden oynatma tamponu (ham arşiv S3'te)")
a = ap.parse_args()
adm = AdminClient({"bootstrap.servers": "kafka:29092"})


def ofsetler():
    c = Consumer({"bootstrap.servers": "kafka:29092", "group.id": "olcum-ofset", "enable.auto.commit": False})
    md = c.list_topics(KONU, timeout=10).topics[KONU]
    sonuc = {}
    for p in sorted(md.partitions):
        dusuk, yuksek = c.get_watermark_offsets(TopicPartition(KONU, p), timeout=10)
        sonuc[p] = yuksek - dusuk
    c.close()
    return sonuc


if a.kur:
    if KONU in adm.list_topics(timeout=10).topics:
        adm.delete_topics([KONU])[KONU].result()
        print(f"silindi: {KONU}")
        time.sleep(3)
    konu = NewTopic(KONU, num_partitions=a.bolum, replication_factor=1,
                    config={"retention.ms": str(a.saklama_saat * 3600 * 1000),
                            "min.insync.replicas": "1",          # tek düğüm; üretimde 3 kopya + 2
                            "compression.type": "producer"})
    for _ in range(10):
        try:
            adm.create_topics([konu])[KONU].result()
            break
        except Exception as e:                                  # silme henüz bitmediyse
            print(f"  bekleniyor: {e}")
            time.sleep(3)
    print(f"✓ {KONU}: {a.bolum} bölüm · 1 kopya · saklama {a.saklama_saat} saat")

if a.dagilim:
    o = ofsetler()
    toplam = sum(o.values())
    ort = toplam / len(o)
    for p, n in o.items():
        print(f"  bölüm {p}: {n:,} kayıt (%{100 * n / toplam:.1f})")
    kaydet("Z3", f"Kafka {len(o)} bölüm, anahtar=ip: en dolu ÷ ortalama", max(o.values()) / ort, "kat",
           kosul=f"{toplam} kayıt · bölüm payları {[round(100 * n / toplam, 1) for n in o.values()]}")

if a.toplam:
    print(sum(ofsetler().values()))
