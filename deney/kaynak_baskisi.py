# -*- coding: utf-8 -*-
"""K3 — tek makinenin kaynak baskısı: ana makinenin swap kullanımı ve boş diski (kanit/olcumler.csv'ye).

Ana makinede çalışır (kapsayıcıda değil): macOS sysctl + df. Deneyler sırasında birkaç kez çalıştırılır.
  python3 deney/kaynak_baskisi.py --not "deney zinciri sırasında"
"""
import argparse, os, re, shutil, subprocess, sys

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("OLCUM_DOSYASI", os.path.join(KOK, "kanit/olcumler.csv"))
sys.path.insert(0, KOK)
from hat.olcum import kaydet

ap = argparse.ArgumentParser()
ap.add_argument("--not", dest="nott", default="")
a = ap.parse_args()

swap = subprocess.run(["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True).stdout
kullanilan = float(re.search(r"used = ([\d.]+)M", swap).group(1)) / 1024
toplam = float(re.search(r"total = ([\d.]+)M", swap).group(1)) / 1024
bos = shutil.disk_usage("/").free / 1e9
bellek = int(subprocess.run(["sysctl", "-n", "hw.memsize"], capture_output=True, text=True).stdout) / 2**30
k = f"ana makine {bellek:.0f} GB RAM · Docker'a 12,5 GB" + (f" · {a.nott}" if a.nott else "")
kaydet("Z11", "ana makine swap kullanımı", kullanilan, "GB", kosul=k + f" · swap dosyaları toplam {toplam:.1f} GB")
kaydet("Z11", "ana makine boş disk", bos, "GB", kosul=k)
