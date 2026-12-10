# -*- coding: utf-8 -*-
"""Servis deposu (MongoDB) ve Elasticsearch'e yazan küçük yardımcılar.

Hem Spark sürücüsünden (foreachBatch / toplu sonuçlar) hem araç kapsayıcısından kullanılır.
Yazmalar anahtarlıdır (upsert / _id): aynı sonuç iki kez yazılırsa ikinci yazma hiçbir şeyi
değiştirmez — akıştaki yeniden oynatmalarda tekrar sayımı önleyen mekanizma budur (H3 idempotentlik).
"""
import json, os, urllib.request

MONGO_ADRES = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")
ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
VERITABANI = "log_servis"


def mongo():
    from pymongo import MongoClient
    return MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=3000)[VERITABANI]


def mongo_upsert(koleksiyon, kayitlar, istemci=None):
    """kayitlar: _id alanı olan sözlükler. Var olan belge yenisiyle değiştirilir (idempotent)."""
    from pymongo import ReplaceOne
    if not kayitlar:
        return 0
    db = istemci if istemci is not None else mongo()
    sonuc = db[koleksiyon].bulk_write([ReplaceOne({"_id": k["_id"]}, k, upsert=True) for k in kayitlar],
                                      ordered=False)
    return sonuc.upserted_count + sonuc.modified_count


def es_toplu(indeks, belgeler, zaman_asimi=30):
    """Elasticsearch _bulk API'sine düz HTTP ile yazar (Spark kapsayıcısında istemci kütüphanesi gerekmez).
    belgeler: (_id, sözlük) çiftleri. Aynı _id ikinci kez yazılırsa belge değiştirilir (idempotent)."""
    def _json(o):   # datetime → ISO 8601 (ES tarih biçimi); saat dilimsiz değerler UTC'dir
        return o.isoformat() if hasattr(o, "isoformat") else str(o)
    satirlar = []
    for _id, b in belgeler:
        satirlar.append(json.dumps({"index": {"_index": indeks, "_id": _id}}))
        satirlar.append(json.dumps(b, ensure_ascii=False, default=_json))
    if not satirlar:
        return 0
    govde = ("\n".join(satirlar) + "\n").encode("utf-8")
    istek = urllib.request.Request(f"{ES_ADRES}/_bulk", data=govde, method="POST",
                                   headers={"Content-Type": "application/x-ndjson"})
    with urllib.request.urlopen(istek, timeout=zaman_asimi) as y:
        cevap = json.loads(y.read())
    if cevap.get("errors"):
        hatalar = [i for i in cevap["items"] if i["index"].get("error")][:3]
        raise RuntimeError(f"Elasticsearch bulk hatası: {hatalar}")
    return len(belgeler)
