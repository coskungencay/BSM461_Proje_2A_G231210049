# -*- coding: utf-8 -*-
"""Bir Spark işinin duvar saatinden bağımsız ölçüleri — Spark UI REST API'sinden (aşama metrikleri).

Neden: bu dizüstünde (16 GB RAM, macOS takas alanı dolu) duvar saati süreleri tekrarlar arasında birkaç kat oynuyor.
Okunan bayt, shuffle baytı ve yürütücü CPU süresi işin YAPTIĞI işi ölçer; makinenin o anki yükünden çok daha az etkilenir.

    from hat.spark_metrik import olc_is
    m = olc_is(spark, lambda: df.collect())
    m["sure_s"], m["cpu_s"], m["girdi_mb"], m["shuffle_yaz_mb"], m["cikti_mb"], m["gorev_s"]
"""
import json, time, urllib.request


def _asamalar(spark):
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    with urllib.request.urlopen(url, timeout=10) as r:
        return {(s["stageId"], s["attemptId"]): s for s in json.load(r)}


def _durgun(spark, onceki_sayi, bekle=5.0):
    """Dinleyici veriyi REST'e geç yansıtabilir: tamamlanan aşama sayısı iki yoklamada değişmeyene kadar bekle."""
    son, t0 = None, time.time()
    while time.time() - t0 < bekle:
        a = _asamalar(spark)
        if son is not None and len(a) == len(son) and len(a) > onceki_sayi:
            return a
        son = a
        time.sleep(0.4)
    return son


def olc_is(spark, fn):
    once = _asamalar(spark)
    t = time.time()
    fn()
    sure = time.time() - t
    sonra = _durgun(spark, len(once))
    yeni = [s for k, s in sonra.items() if k not in once]
    topla = lambda alan: sum(s.get(alan, 0) for s in yeni)
    return {
        "sure_s": sure,
        "cpu_s": topla("executorCpuTime") / 1e9,          # ns → s, bütün görevlerin toplamı
        "gorev_s": topla("executorRunTime") / 1e3,        # ms → s, bütün görevlerin toplamı (G/Ç beklemesi dahil)
        "girdi_mb": topla("inputBytes") / 1e6,
        "cikti_mb": topla("outputBytes") / 1e6,
        "shuffle_yaz_mb": topla("shuffleWriteBytes") / 1e6,
        "shuffle_oku_mb": topla("shuffleReadBytes") / 1e6,
        "asama": len(yeni),
    }
