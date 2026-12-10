# -*- coding: utf-8 -*-
"""Elasticsearch indeks şablonları (Z9) — eşleme (mapping) ve analizör kararları burada.

  docker compose exec araclar python servis/es_kur.py

web-loglari-YYYY.MM.DD  günlük indeksler: 30 günlük saklama = en eski indeksi silmek (tek işlem, ucuz).
                        Belge belge silmek (delete_by_query) hem yavaş hem segmentleri şişirir.
log-metrik              akış işinin pencere sonuçları (A1 5xx oranı, A2 rota p95) — Kibana panosu bunu da gösterir.

Analizör kararları:
  • Alanların çoğu keyword: log aramasında sorgular tam eşleşme ve toplama (terms) üzerinedir; metin analizi
    gereksiz yere indeksi büyütür.
  • ip → "ip" tipi: CIDR sorgusu yapılabilir (ör. 10.37.0.0/16). Maskeli (/24) olduğu için KVKK ile uyumlu.
  • yol → keyword + "hiyerarsi" alt alanı (path_hierarchy belirteçleyici): /api/stok/45 → /api, /api/stok,
    /api/stok/45. "/api altındaki her şey" sorgusu tek terimle çalışır. standard analizör yolu sözcüklere böler
    (api, stok, 45) ve hiyerarşiyi kaybeder; karşılaştırma için "standart" alt alanı da tutulur (es_sorgu.py ölçer).
  • ajan → text (standard) + keyword: "bot" gibi sözcükle arama ve tam değerle toplama.
  • dynamic: strict — üreticiden beklenmeyen bir alan gelirse indeksleme hata verir, eşleme sessizce büyümez
    (mapping patlaması bir kırılma noktasıdır: rapor §11).
"""
import sys
sys.path.insert(0, "/kit")
from elasticsearch import Elasticsearch
from hat.servis import ES_ADRES

es = Elasticsearch(ES_ADRES, request_timeout=60)

LOG_SABLONU = {
    "index_patterns": ["web-loglari-*"],
    "priority": 200,
    "template": {
        "settings": {
            "number_of_shards": 1,          # gün başına ~200 bin belge, onlarca MB: tek parça yeter (rapor §9)
            "number_of_replicas": 0,        # tek düğüm: kopya yerleşemez (üretimde 1)
            "refresh_interval": "5s",       # aranabilir olma gecikmesi ↔ indeksleme maliyeti
            "analysis": {
                "tokenizer": {"yol_hiyerarsi": {"type": "path_hierarchy", "delimiter": "/"}},
                "analyzer": {"yol_hiyerarsi": {"type": "custom", "tokenizer": "yol_hiyerarsi"}},
            },
        },
        "mappings": {
            "dynamic": "strict",
            "properties": {
                "olay_zamani": {"type": "date"},
                "ip": {"type": "ip"},
                "ip_takma": {"type": "keyword"},
                "ulke": {"type": "keyword"},
                "kurum_turu": {"type": "keyword"},
                "yontem": {"type": "keyword"},
                "yol": {"type": "keyword", "fields": {
                    "hiyerarsi": {"type": "text", "analyzer": "yol_hiyerarsi", "search_analyzer": "keyword"},
                    "standart": {"type": "text", "analyzer": "standard"}}},
                "rota": {"type": "keyword"},
                "durum": {"type": "short"},
                "durum_sinifi": {"type": "keyword"},
                "bayt": {"type": "long"},
                "sure_ms": {"type": "float"},
                "ajan": {"type": "text", "fields": {"ham": {"type": "keyword"}}},
                "bot": {"type": "boolean"},
                "saat_tr": {"type": "byte"},
            },
        },
    },
}

METRIK = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "5s"},
    "mappings": {"dynamic": "strict", "properties": {
        "tur": {"type": "keyword"}, "etiket": {"type": "keyword"},
        "pencere_bas": {"type": "date"}, "pencere_bit": {"type": "date"},
        "istek": {"type": "long"}, "hata_5xx": {"type": "long"}, "oran_5xx": {"type": "float"},
        "esik": {"type": "float"}, "alarm": {"type": "boolean"},
        "rota": {"type": "keyword"}, "p95_ms": {"type": "float"}, "ort_ms": {"type": "float"},
        "son_gelis": {"type": "date"}, "yazma_zamani": {"type": "date"},
        "gecikme_s": {"type": "float"}, "yigin": {"type": "long"}}},
}

es.indices.put_index_template(name="web-loglari", **LOG_SABLONU)
print("✓ indeks şablonu: web-loglari-* (günlük indeksler)")
if not es.indices.exists(index="log-metrik"):
    es.indices.create(index="log-metrik", **METRIK)
    print("✓ indeks: log-metrik")
else:
    print("· log-metrik zaten var")
