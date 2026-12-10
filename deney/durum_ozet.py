# -*- coding: utf-8 -*-
"""K6 — akış işinin durum deposu (üretim akışından): satır başına bellek, kartın hızına ölçekleme.

Tekrar ayıklama (dropDuplicatesWithinWatermark) ve pencere toplaması watermark süresince durum tutar. Kararlı
durumda tekrar ayıklama satırı ≈ hız × watermark. Üretim akışı watermark'tan kısa sürdüğü için kararlı duruma
varmaz: burada satır başına bayt ÖLÇÜLÜR, kartın hızına ölçekleme raporda hesaptır (rapor/olustur.py HESAP).
  docker compose exec -T araclar python deney/durum_ozet.py
"""
import json, sys
sys.path.insert(0, "/kit")
from hat.olcum import kaydet

kayitlar = [json.loads(s) for s in open("/kit/kanit/akis/ilerleme.jsonl")]
for sorgu in ["a1", "a2"]:
    k = [r for r in kayitlar if r["sorgu"] == sorgu and r["durum_satir"]]
    if not k:
        print(f"{sorgu}: kayıt yok"); continue
    en = max(k, key=lambda r: r["durum_satir"])
    bayt_satir = en["durum_bellek_b"] / en["durum_satir"]
    hizlar = sorted(r["girdi_hizi"] for r in k if r["girdi"])
    hiz = hizlar[len(hizlar) // 2] if hizlar else 0
    print(f"{sorgu}: en çok {en['durum_satir']} durum satırı · {en['durum_bellek_b'] / 1e6:.1f} MB · "
          f"{bayt_satir:.0f} B/satır · medyan girdi hızı {hiz} olay/s")
    kosul = f"üretim akışı · yığın {en['yigin']} · medyan girdi hızı {hiz} olay/s · watermark 30 dk"
    kaydet("Z11", f"durum deposu [{sorgu}]: en çok satır (üretim akışı)", en["durum_satir"], "satır", kosul=kosul)
    kaydet("Z11", f"durum deposu [{sorgu}]: bellek (üretim akışı)", en["durum_bellek_b"] / 1e6, "MB", kosul=kosul)
    kaydet("Z11", f"durum deposu [{sorgu}]: satır başına bellek", bayt_satir, "B/satır",
           kosul=kosul + " · RocksDB'nin bildirdiği bellek (memoryUsedBytes)")
    if en.get("durum_sst_b"):
        kaydet("Z11", f"durum deposu [{sorgu}]: RocksDB SST dosyaları (üretim akışı)", en["durum_sst_b"] / 1e6, "MB", kosul=kosul)
        kaydet("Z11", f"durum deposu [{sorgu}]: satır başına disk", en["durum_sst_b"] / en["durum_satir"], "B/satır", kosul=kosul)
