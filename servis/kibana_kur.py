# -*- coding: utf-8 -*-
"""Kibana panosu (Z9, şablonun "pano" kısmı) — elle tıklamadan, betikle kurulur (yeniden üretilebilir).

  docker compose exec araclar python servis/kibana_kur.py
  → http://localhost:5601/app/dashboards#/view/bsm461-log-pano

Paneller Vega-Lite ile yazılır: her panel kendi Elasticsearch sorgusunu taşır, Kibana sürümüne bağlı
görselleştirme biçimlerine (Lens) bağımlı değildir. Pano 10 saniyede bir yenilenir (akış işinin tetik süresi).
"""
import json, sys, time, urllib.request

KIBANA = "http://kibana:5601"


def istek(yol, govde, yontem="POST"):
    r = urllib.request.Request(KIBANA + yol, data=json.dumps(govde).encode(), method=yontem,
                               headers={"kbn-xsrf": "true", "Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=60) as y:
        return json.loads(y.read() or b"{}")


for _ in range(60):                       # Kibana açılışı bir dakika sürebilir
    try:
        with urllib.request.urlopen(KIBANA + "/api/status", timeout=5) as y:
            if json.loads(y.read())["status"]["overall"]["level"] == "available":
                break
    except Exception:
        pass
    time.sleep(5)

for id_, baslik, zaman, ad in [("dv-web-loglari", "web-loglari-*", "olay_zamani", "Web logları (maskeli)"),
                               ("dv-log-metrik", "log-metrik", "pencere_bas", "Akış sonuçları (A1/A2)")]:
    istek("/api/data_views/data_view", {"data_view": {"id": id_, "title": baslik, "timeFieldName": zaman, "name": ad},
                                         "override": True})
    print(f"✓ veri görünümü: {baslik}")

try:                                      # "Help us improve the Elastic Stack" afişi panonun üstünü kaplamasın
    r = urllib.request.Request(KIBANA + "/internal/telemetry/userHasSeenNotice", method="PUT",
                               headers={"kbn-xsrf": "true", "elastic-api-version": "2",
                                        "x-elastic-internal-origin": "kibana"})
    urllib.request.urlopen(r, timeout=30).read()
except Exception as e:
    print(f"ℹ️  telemetri afişi kapatılamadı ({e}) — panoyu etkilemez")


def vega(spec):
    return json.dumps(spec, ensure_ascii=False)


def sorgu(zaman_alani, *filtre):
    """Panonun zaman aralığı ve filtreleri + panelin kendi filtresi. Kibana, "%context%": true ile body.query'nin
    birlikte kullanılmasına izin vermez; panelin kendi sorgusu olduğunda bağlam bu yer tutucularla eklenir."""
    return {"bool": {"must": ["%dashboard_context-must_clause%", {"range": {zaman_alani: {"%timefilter%": True}}}],
                     "filter": ["%dashboard_context-filter_clause%", *filtre],
                     "must_not": ["%dashboard_context-must_not_clause%"]}}


TRAFIK = {
    "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
    "title": "Dakika başına istek ve 5xx oranı (loglar)",
    "data": {"url": {"%context%": True, "%timefield%": "olay_zamani", "index": "web-loglari-*",
                     "body": {"size": 0, "aggs": {"z": {
                         "date_histogram": {"field": "olay_zamani", "interval": {"%autointerval%": True},
                                            "min_doc_count": 0},
                         "aggs": {"h": {"filter": {"term": {"durum_sinifi": "5xx"}}}}}}}},
             "format": {"property": "aggregations.z.buckets"}},
    "transform": [{"calculate": "datum.h.doc_count / max(datum.doc_count, 1)", "as": "oran"}],
    "layer": [
        {"mark": {"type": "area", "opacity": 0.35, "color": "#2f5d8c"},
         "encoding": {"x": {"field": "key", "type": "temporal", "title": None, "axis": {"format": "%H:%M"}},
                      "y": {"field": "doc_count", "type": "quantitative", "title": "istek"}}},
        {"mark": {"type": "line", "color": "#c23b3b", "strokeWidth": 1.5},
         "encoding": {"x": {"field": "key", "type": "temporal"},
                      "y": {"field": "oran", "type": "quantitative", "title": "5xx oranı", "axis": {"format": "%"}}}}],
    "resolve": {"scale": {"y": "independent"}},
}

# Panoda görünen akış koşuları: üretim akışı (etiket "") ve sunumdaki canlı gösterim (calistir.sh demo).
# Deneylerin etiketli koşuları (k1, k2, …) panoya karışmaz.
PANO_ETIKET = {"terms": {"etiket": ["", "demo"]}}

A1 = {
    "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
    "title": "A1 · 5 dk pencerede 5xx oranı ve eşik (akış)",
    "data": {"url": {"index": "log-metrik",
                     "body": {"size": 5000, "_source": ["oran_5xx", "esik", "alarm", "gecikme_s"],
                              # zaman ES'den epoch ms: kaynaktaki saat dilimsiz metni Vega yerel saat sanar
                              "docvalue_fields": [{"field": "pencere_bas", "format": "epoch_millis"}],
                              "query": sorgu("pencere_bas", {"term": {"tur": "5xx"}}, PANO_ETIKET),
                              "sort": [{"pencere_bas": "asc"}]}},
             "format": {"property": "hits.hits"}},
    "transform": [{"calculate": "toNumber(datum.fields.pencere_bas[0])", "as": "t"},
                  {"calculate": "datum._source.oran_5xx", "as": "oran"},
                  {"calculate": "datum._source.esik", "as": "esik"},
                  {"calculate": "datum._source.alarm ? 'alarm' : 'normal'", "as": "durum"}],
    "layer": [
        {"mark": {"type": "line", "color": "#2f5d8c"},
         "encoding": {"x": {"field": "t", "type": "temporal", "title": None, "axis": {"format": "%H:%M"}},
                      "y": {"field": "oran", "type": "quantitative", "title": "5xx oranı", "axis": {"format": "%"}}}},
        {"mark": {"type": "point", "filled": True, "size": 30},
         "encoding": {"x": {"field": "t", "type": "temporal"}, "y": {"field": "oran", "type": "quantitative"},
                      "color": {"field": "durum", "type": "nominal",
                                "scale": {"domain": ["normal", "alarm"], "range": ["#2f5d8c", "#c23b3b"]}}}},
        {"mark": {"type": "rule", "color": "#c23b3b", "strokeDash": [4, 3]},
         "encoding": {"y": {"aggregate": "max", "field": "esik", "type": "quantitative"}}}],
}

A2 = {
    "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
    "title": "A2 · en yavaş rotalar — son pencerede p95 (akış)",
    "data": {"url": {"index": "log-metrik",
                     "body": {"size": 0, "query": sorgu("pencere_bas", {"term": {"tur": "rota"}}, PANO_ETIKET),
                              "aggs": {"r": {"terms": {"field": "rota", "size": 20},
                                             "aggs": {"son": {"top_hits": {"size": 1, "sort": [{"pencere_bas": "desc"}],
                                                                           "_source": ["p95_ms"]}}}}}}},
             "format": {"property": "aggregations.r.buckets"}},
    "transform": [{"calculate": "datum.son.hits.hits[0]._source.p95_ms", "as": "p95"}],
    "mark": {"type": "bar", "color": "#d9822b"},
    "encoding": {"y": {"field": "key", "type": "nominal", "sort": "-x", "title": None},
                 "x": {"field": "p95", "type": "quantitative", "title": "p95 süre (ms)"}},
}

TAZELIK = {
    "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
    "title": "Uyarı tazeliği: son olayın varışından sonucun yazılmasına (s) — kart sınırı 30 s",
    "data": A1["data"],
    "transform": [{"calculate": "toNumber(datum.fields.pencere_bas[0])", "as": "t"},
                  {"calculate": "datum._source.gecikme_s", "as": "g"}],
    "layer": [{"mark": {"type": "point", "size": 12, "color": "#2f5d8c"},
               "encoding": {"x": {"field": "t", "type": "temporal", "title": None, "axis": {"format": "%H:%M"}},
                            "y": {"field": "g", "type": "quantitative", "title": "s"}}},
              {"mark": {"type": "rule", "color": "#c23b3b", "strokeDash": [4, 3]}, "encoding": {"y": {"datum": 30}}}],
}

HATA_ROTA = {
    "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
    "title": "En çok 5xx üreten rotalar (loglar)",
    "data": {"url": {"index": "web-loglari-*",
                     "body": {"size": 0, "query": sorgu("olay_zamani", {"term": {"durum_sinifi": "5xx"}}),
                              "aggs": {"r": {"terms": {"field": "rota", "size": 13}}}}},
             "format": {"property": "aggregations.r.buckets"}},
    "mark": {"type": "bar", "color": "#c23b3b"},
    "encoding": {"y": {"field": "key", "type": "nominal", "sort": "-x", "title": None},
                 "x": {"field": "doc_count", "type": "quantitative", "title": "5xx sayısı"}},
}

paneller = [("v-trafik", TRAFIK, 0, 0, 48, 13), ("v-a1", A1, 0, 13, 24, 14), ("v-a2", A2, 24, 13, 24, 14),
            ("v-tazelik", TAZELIK, 0, 27, 24, 12), ("v-hata-rota", HATA_ROTA, 24, 27, 24, 12)]
for id_, spec, *_ in paneller:
    vis = {"title": spec["title"], "type": "vega", "aggs": [], "params": {"spec": vega(spec)}}
    istek(f"/api/saved_objects/visualization/{id_}?overwrite=true",
          {"attributes": {"title": spec["title"], "visState": json.dumps(vis, ensure_ascii=False), "uiStateJSON": "{}",
                          "description": "", "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                              {"query": {"query": "", "language": "kuery"}, "filter": []})}}})
    print(f"✓ panel: {spec['title']}")

panels = [{"type": "visualization", "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(i)}, "panelIndex": str(i),
           "embeddableConfig": {"enhancements": {}}, "panelRefName": f"panel_{i}"}
          for i, (_, _, x, y, w, h) in enumerate(paneller)]
refs = [{"name": f"{i}:panel_{i}", "type": "visualization", "id": id_} for i, (id_, *_) in enumerate(paneller)]
istek("/api/saved_objects/dashboard/bsm461-log-pano?overwrite=true",
      {"attributes": {"title": "BSM461 · Web sunucu logları — G231210049",
                      "description": "Şablon 1 · loglar (web-loglari-*) ve akış sonuçları (log-metrik)",
                      "panelsJSON": json.dumps(panels), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": True}),
                      "timeRestore": True, "timeFrom": "now-15d", "timeTo": "now",
                      "refreshInterval": {"pause": False, "value": 10000},
                      "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})}},
       "references": refs})
print("✓ pano: http://localhost:5601/app/dashboards#/view/bsm461-log-pano")
