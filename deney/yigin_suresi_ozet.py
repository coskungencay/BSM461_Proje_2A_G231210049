# -*- coding: utf-8 -*-
"""Akış yığınının süresi nereye gidiyor? (Spark StreamingQueryProgress.durationMs kırılımı, üretim akışından)

  addBatch       : yığının kendisi — okuma, ayrıştırma, durum deposu, havuza (Delta / foreachBatch → Mongo, ES) yazma
  walCommit      : yığının ofset aralığını checkpoint'e (S3) yazmak — işlemeden ÖNCE
  commitOffsets  : yığının bittiğini checkpoint'e (S3) yazmak — işledikten SONRA
  latestOffset, queryPlanning, getBatch : Kafka'ya sorma, planlama
  docker compose exec -T araclar python deney/yigin_suresi_ozet.py [--ek _k2]
"""
import argparse, json, statistics, sys
sys.path.insert(0, "/kit")
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--ek", default="")
a = ap.parse_args()
kayit = [json.loads(s) for s in open(f"/kit/kanit/akis/ilerleme{a.ek}.jsonl")]
for sorgu in sorted({r["sorgu"] for r in kayit}):
    k = [r for r in kayit if r["sorgu"] == sorgu and r["girdi"] and r.get("sure_detay")]
    if len(k) < 5:
        continue
    k = k[2:]                                               # ilk iki yığın: JVM ısınması, ilk planlama
    toplam = statistics.median(r["sure_detay"].get("triggerExecution", 0) for r in k)
    print(f"{sorgu}: {len(k)} yığın · medyan yığın süresi {toplam / 1000:.1f} s")
    for parca in ["addBatch", "walCommit", "commitOffsets", "latestOffset", "queryPlanning", "getBatch"]:
        m = statistics.median(r["sure_detay"].get(parca, 0) for r in k)
        print(f"   {parca:<14} medyan {m:>7.0f} ms")
        kaydet("Z11", f"yığın süresi kırılımı [{sorgu}] {parca} · medyan", m / 1000, "s", len(k),
               f"ilerleme{a.ek}.jsonl · dolu yığınlar, ilk 2 hariç")
    kaydet("Z11", f"yığın süresi kırılımı [{sorgu}] toplam · medyan", toplam / 1000, "s", len(k),
           f"ilerleme{a.ek}.jsonl · tetik 10 s")
