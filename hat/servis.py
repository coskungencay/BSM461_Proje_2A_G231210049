# -*- coding: utf-8 -*-
"""Servis deposu (MongoDB) ve Elasticsearch'e yazan küçük yardımcılar.

Hem Spark sürücüsünden (foreachBatch / toplu sonuçlar) hem araç kapsayıcısından kullanılır.
Yazmalar anahtarlıdır (upsert / _id): aynı sonuç iki kez yazılırsa ikinci yazma hiçbir şeyi
değiştirmez — akıştaki yeniden oynatmalarda tekrar sayımı önleyen mekanizma budur (H3 idempotentlik).
"""
import json, os, time, urllib.error, urllib.request

MONGO_ADRES = os.environ.get("MONGO_ADRES", "mongodb://mongo:27017")
ES_ADRES = os.environ.get("ES_ADRES", "http://elasticsearch:9200")
VERITABANI = "log_servis"


def mongo():
    from pymongo import MongoClient
    return MongoClient(MONGO_ADRES, serverSelectionTimeoutMS=3000)[VERITABANI]


def _dayanikli(yaz, ne, gecici):
    """Geçici bağlantı hatasında 1, 2, 4, 8, 15 s arayla yeniden dener (toplam ~30 s). Yazmalar idempotent
    olduğu için yeniden denemek güvenlidir. Servis gerçekten düşmüşse son hata yükselir; akış sorgusu durur ve
    checkpoint'ten yeniden başlatılınca aynı yığını yeniden yazar."""
    for bekle in (1, 2, 4, 8, 15, None):
        try:
            return yaz()
        except gecici as e:
            if bekle is None:
                raise
            print(f"  ⚠️ {ne} yazılamadı ({type(e).__name__}); {bekle} s sonra yeniden", flush=True)
            time.sleep(bekle)


def mongo_upsert(koleksiyon, kayitlar, istemci=None):
    """kayitlar: _id alanı olan sözlükler. Var olan belge yenisiyle değiştirilir (idempotent)."""
    from pymongo import ReplaceOne
    from pymongo.errors import ConnectionFailure      # sunucu seçimi zaman aşımı, kopan bağlantı
    if not kayitlar:
        return 0
    istekler = [ReplaceOne({"_id": k["_id"]}, k, upsert=True) for k in kayitlar]

    def yaz():
        db = istemci if istemci is not None else mongo()
        return db[koleksiyon].bulk_write(istekler, ordered=False)
    sonuc = _dayanikli(yaz, f"MongoDB {koleksiyon}", ConnectionFailure)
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
    def yaz():
        with urllib.request.urlopen(istek, timeout=zaman_asimi) as y:
            return json.loads(y.read())
    cevap = _dayanikli(yaz, f"Elasticsearch {indeks}", (urllib.error.URLError, TimeoutError, ConnectionError))
    if cevap.get("errors"):
        hatalar = [i for i in cevap["items"] if i["index"].get("error")][:3]
        raise RuntimeError(f"Elasticsearch bulk hatası: {hatalar}")
    return len(belgeler)
