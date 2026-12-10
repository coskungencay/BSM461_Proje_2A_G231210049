# -*- coding: utf-8 -*-
"""Ölçüm kaydı — projedeki her sayı buradan kanit/olcumler.csv dosyasına yazılır.

Kural (yönerge §4): raporda geçen her sayının bir ölçümü olmalı. Bu yüzden betikler bir sayıyı
ekrana basmakla kalmaz, buraya da yazar: ne ölçüldü, değeri, birimi, kaç kez tekrarlandı,
hangi betik/komutla ve hangi koşulda.

Spark kapsayıcısı da araç kapsayıcısı da depo kökünü /kit olarak görür; ikisi de aynı dosyaya yazar.
"""
import csv, os, sys, socket
from datetime import datetime, timezone

DOSYA = os.environ.get("OLCUM_DOSYASI", "/kit/kanit/olcumler.csv")
KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))     # depo kökü (kapsayıcıda /kit)
ALANLAR = ["zaman_utc", "bilesen", "olcum", "deger", "birim", "tekrar", "kaynak", "kosul"]


def kaydet(bilesen, olcum, deger, birim, tekrar=1, kosul=""):
    """Bir ölçümü kanit/olcumler.csv'ye ekler ve ekrana da yazar."""
    os.makedirs(os.path.dirname(DOSYA), exist_ok=True)
    yeni = not os.path.exists(DOSYA)
    if isinstance(deger, float):
        deger = round(deger, 4)
    satir = {
        "zaman_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "bilesen": bilesen, "olcum": olcum, "deger": deger, "birim": birim, "tekrar": tekrar,
        "kaynak": os.path.relpath(os.path.abspath(sys.argv[0]), KOK) if sys.argv and sys.argv[0] else socket.gethostname(),
        "kosul": kosul,
    }
    with open(DOSYA, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=ALANLAR)
        if yeni:
            w.writeheader()
        w.writerow(satir)
    print(f"  📏 [{bilesen}] {olcum}: {deger} {birim}" + (f"  (n={tekrar})" if tekrar != 1 else "") + (f"  · {kosul}" if kosul else ""))
    return deger
