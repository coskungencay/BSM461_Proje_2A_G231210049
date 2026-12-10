# -*- coding: utf-8 -*-
"""K1 özet — Kafka kesintisinde akış işine ne oldu? Günlüklerden zaman çizelgesi (kanit/olcumler.csv'ye).

Ana makinede çalışır; deney/kirilma_kafka.sh'ın bıraktığı günlükleri okur:
  -zaman.log   : ana makine saatiyle (yerel) stop / start / hazır / yeniden başlatma anları
  -akis.log    : Spark günlüğü (UTC) — sorgunun "terminated with error" anı ve sebebi
  -akis-2.log  : checkpoint'ten yeniden başlatılan işin ilk yığını (birikmiş iş)
  python3 deney/kafka_kesinti_ozet.py --kapali 60
"""
import argparse, os, re, sys, time
from datetime import datetime, timedelta

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("OLCUM_DOSYASI", os.path.join(KOK, "kanit/olcumler.csv"))
sys.path.insert(0, KOK)
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--kapali", type=int, required=True)
ap.add_argument("--sabir", type=int, default=0, help="akış işi --kafka-sabir ile çalıştıysa (çare denemesi)")
a = ap.parse_args()
EK = f"-sabir{a.sabir}" if a.sabir else ""
L = os.path.join(KOK, f"kanit/kirilma-deneyi-kafka-{a.kapali}s{EK}")
DENEY = f"Kafka {a.kapali} s kapalı" + (f", sabır {a.sabir}" if a.sabir else "")
YEREL = timedelta(seconds=time.localtime().tm_gmtoff)        # zaman.log yerel saat, Spark günlüğü UTC


def saat(s):
    return datetime.strptime(s, "%H:%M:%S")


zaman = {}
for satir in open(f"{L}-zaman.log", encoding="utf-8"):
    m = re.match(r"(\d\d:\d\d:\d\d) → (.*)", satir)
    if m:
        t, olay = saat(m.group(1)), m.group(2)
        anahtar = ("stop" if "stop kafka" in olay else "start" if "start kafka" in olay else
                   "hazir" if "yeniden hazır" in olay else "yeniden" if "yeniden başlatılıyor" in olay else None)
        if anahtar:
            zaman[anahtar] = t
print(f"{DENEY}: " + " · ".join(f"{k} {v:%H:%M:%S}" for k, v in zaman.items()))

akis = open(f"{L}-akis.log", encoding="utf-8", errors="replace").read()
m = re.search(r"^(\d\d:\d\d:\d\d) ERROR MicroBatchExecution: Query (\S+) .*terminated with error", akis, re.M)
if m:
    olum = saat(m.group(1)) + YEREL
    sebep = re.search(r"Caused by: ([\w.$]+): (.*)", akis[m.end():])
    sebep = f"{sebep.group(1).split('.')[-1]}: {sebep.group(2).strip()}" if sebep else "?"
    sure = (olum - zaman["stop"]).total_seconds() % 86400
    print(f"  akış işi öldü: {olum:%H:%M:%S} (Kafka durdurulduktan {sure:.0f} s sonra) · {m.group(2)} · {sebep}")
    kaydet("Z11", f"{DENEY}: akış işinin ölmesine kadar geçen süre", sure, "s",
           kosul=f"docker compose stop kafka → ilk sorgu 'terminated with error' · sebep {sebep} · local[*] (görev yeniden denenmez)")
else:
    print("  akış işi kesintiyi atlattı (terminated yok)")
    kaydet("Z11", f"{DENEY}: akış işinin ölmesine kadar geçen süre", -1, "s",
           kosul="-1 = ölmedi: günlükte 'terminated with error' yok" + (f" · fetchOffset.numRetries {a.sabir} × 10 s" if a.sabir else ""))
if "start" in zaman and "hazir" in zaman:
    kaydet("Z11", f"{DENEY}: Kafka'nın yeniden hazır olması", (zaman["hazir"] - zaman["start"]).total_seconds(), "s",
           kosul="docker compose start → kafka-broker-api-versions cevap veriyor")

ikinci = f"{L}-akis-2.log"
if not os.path.exists(ikinci):                              # iş ölmediyse birikmiş iş aynı günlükte: en büyük yığın
    yiginlar = re.findall(r"\[bronz_k1\] yığın (\d+): (\d+) olay · ([\d.]+) olay/s işlendi · (\d+) ms", akis)
    if yiginlar:
        y = max(yiginlar, key=lambda t: int(t[1]))
        print(f"  iş ayakta kaldı: kesintiden sonraki en büyük bronz yığını {y[1]} olay · {int(y[3]) / 1000:.1f} s")
        kaydet("Z11", f"{DENEY}: kesintiden sonraki ilk yığın", int(y[1]), "olay",
               kosul=f"bronz · iş durmadan · yığın {y[0]} · {int(y[3]) / 1000:.1f} s sürdü · tetik 10 s")
else:
    m = re.search(r"\[bronz_k1\] yığın (\d+): (\d+) olay · ([\d.]+) olay/s işlendi · (\d+) ms", open(ikinci, encoding="utf-8").read())
    if m:
        print(f"  yeniden başlatma: ilk bronz yığını {m.group(2)} olay · {int(m.group(4)) / 1000:.1f} s")
        kaydet("Z11", f"{DENEY}: yeniden başlatmada ilk yığın", int(m.group(2)), "olay",
               kosul=f"bronz · checkpoint'ten · yığın {m.group(1)} · {int(m.group(4)) / 1000:.1f} s sürdü · tetik 10 s")

uretici = open(f"{L}-uretici.log", encoding="utf-8", errors="replace").read()
zaman_asimi = len(re.findall(r"timed out|Message timed out|_MSG_TIMED_OUT", uretici))
hata = len(re.findall(r"\|FAIL\|", uretici))
print(f"  üretici günlüğü: {hata} bağlantı hatası satırı · {zaman_asimi} 'timed out' satırı")
kaydet("Z11", f"{DENEY}: üretici günlüğünde teslim zaman aşımı satırı", zaman_asimi, "satır",
       kosul=f"üretici on_delivery dinlemiyor · {hata} bağlantı hatası satırı (librdkafka FAIL)")
