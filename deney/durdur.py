# -*- coding: utf-8 -*-
"""Kapsayıcı içinde, komut satırı verilen deseni içeren süreçlere SIGINT gönderir (araclar imajında pkill yok).

  docker compose exec -T araclar python deney/durdur.py "es_indeksle.py --kafka"
"""
import os, signal, sys

desen = sys.argv[1]
for pid in filter(str.isdigit, os.listdir("/proc")):
    try:
        komut = open(f"/proc/{pid}/cmdline", "rb").read().replace(b"\0", b" ").decode(errors="replace")
    except OSError:
        continue
    if desen in komut and "durdur.py" not in komut:
        os.kill(int(pid), signal.SIGINT)
        print(f"SIGINT → {pid} {komut.strip()}")
