# -*- coding: utf-8 -*-
"""Z9 — Elasticsearch: bir arama ve bir toplama sorgusu + analizör karşılaştırması (path_hierarchy ↔ standard).

  docker compose exec araclar python servis/es_sorgu.py

Çıktılar kanit/es-sorgu.txt ve kanit/olcumler.csv'ye yazılır.
"""
import json, statistics, sys, time
sys.path.insert(0, "/kit")
from elasticsearch import Elasticsearch
from hat.servis import ES_ADRES
from hat.olcum import kaydet

es = Elasticsearch(ES_ADRES, request_timeout=60)
IDX = "web-loglari-*"
cikti = open("/kit/kanit/es-sorgu.txt", "w", encoding="utf-8")


def yaz(s=""):
    print(s)
    cikti.write(s + "\n")


def sure(govde, n=20):
    s = []
    for _ in range(n):
        s.append(es.search(index=IDX, **govde)["took"])
    return statistics.median(s), max(s)


# Son günü bul (veri geçmiş tarihli)
son = es.search(index=IDX, size=0, aggs={"son": {"max": {"field": "olay_zamani"}}})["aggregations"]["son"]["value_as_string"]
yaz(f"indekslerdeki son olay: {son}")
yaz(f"belge sayısı: {es.count(index=IDX)['count']:,}")

# ── 1. Analizör: aynı yol nasıl belirteçlere ayrılıyor? ───────────────────
# _analyze joker (*) kabul etmez: şablonun uygulandığı somut bir günlük indeks verilir (analizör tanımı oradadır)
somut = sorted(es.indices.get(index=IDX).keys())[-1]
for alan, analizor in [("hiyerarsi", "yol_hiyerarsi"), ("standart", "standard")]:
    b = es.indices.analyze(index=somut, analyzer=analizor, text="/api/stok/45")["tokens"]
    yaz(f"'/api/stok/45' → {analizor}: {[t['token'] for t in b]}")

yaz("\n# Aynı sorgu iki analizörle: '/api/stok' altındaki istekler")
for alan in ["yol.hiyerarsi", "yol.standart"]:
    n = es.count(index=IDX, query={"match": {alan: "/api/stok"}})["count"]
    yaz(f"  match {alan} = '/api/stok' → {n:,} belge")
    kaydet("Z9", f"'/api/stok' araması · {alan}", n, "belge")
dogru = es.count(index=IDX, query={"prefix": {"yol": "/api/stok/"}})["count"]
yaz(f"  doğru cevap (keyword prefix '/api/stok/') → {dogru:,} belge")
kaydet("Z9", "'/api/stok' doğru cevap (prefix)", dogru, "belge")

# ── 2. Arama: son gün, /api altında, 1 sn'den yavaş 5xx, en yoğun /16 bloktan ──
blok = es.search(index=IDX, size=0, aggs={"ip": {"terms": {"field": "ip", "size": 1}}})["aggregations"]["ip"]["buckets"][0]["key"]
cidr = ".".join(blok.split(".")[:2]) + ".0.0/16"
ARAMA = {"query": {"bool": {"filter": [
            {"range": {"olay_zamani": {"gte": f"{son}||-1d"}}},
            {"match": {"yol.hiyerarsi": "/api"}},
            {"term": {"durum_sinifi": "5xx"}},
            {"range": {"sure_ms": {"gt": 1000}}},
            {"term": {"ip": cidr}}]}},
         "sort": [{"sure_ms": "desc"}], "size": 5,
         "_source": ["olay_zamani", "ip", "yol", "durum", "sure_ms", "kurum_turu"]}
r = es.search(index=IDX, **ARAMA)
yaz(f"\n# Arama: son 24 saat · /api altı · 5xx · >1000 ms · {cidr} bloğu")
yaz(json.dumps(ARAMA["query"], ensure_ascii=False))
yaz(f"  {r['hits']['total']['value']:,} sonuç ({r['took']} ms); en yavaş 5:")
for h in r["hits"]["hits"]:
    yaz(f"    {h['_source']}")
p50, en = sure(ARAMA)
kaydet("Z9", "arama sorgusu süresi (ES took) · medyan", p50, "ms", 20, f"{cidr}, 5xx, /api, >1 s")

# ── 3. Toplama: saatlik 5xx oranı + rota başına p95 ───────────────────────
TOPLAMA = {"size": 0, "query": {"range": {"olay_zamani": {"gte": f"{son}||-1d"}}},
           "aggs": {
               "saat": {"date_histogram": {"field": "olay_zamani", "fixed_interval": "1h"},
                        "aggs": {"hata": {"filter": {"term": {"durum_sinifi": "5xx"}}},
                                 "oran": {"bucket_script": {"buckets_path": {"h": "hata._count", "t": "_count"},
                                                            "script": "params.h / params.t"}}}},
               "rota": {"terms": {"field": "rota", "size": 13},
                        "aggs": {"p95": {"percentiles": {"field": "sure_ms", "percents": [95]}}}}}}
r = es.search(index=IDX, **TOPLAMA)
yaz(f"\n# Toplama: son 24 saat — saatlik 5xx oranı ve rota başına p95 ({r['took']} ms)")
for b in r["aggregations"]["saat"]["buckets"]:
    yaz(f"  {b['key_as_string']}  istek {b['doc_count']:>6,}  5xx %{100 * b['oran']['value']:.1f}")
yaz("  rota p95 (ms):")
for b in sorted(r["aggregations"]["rota"]["buckets"], key=lambda b: -b["p95"]["values"]["95.0"]):
    yaz(f"    {b['key']:<16} {b['p95']['values']['95.0']:>8.1f} ms  ({b['doc_count']:,} istek)")
p50, en = sure(TOPLAMA)
kaydet("Z9", "toplama sorgusu süresi (ES took) · medyan", p50, "ms", 20, "date_histogram 1h + filter + bucket_script + terms/percentiles")
cikti.close()
