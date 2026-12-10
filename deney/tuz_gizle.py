# -*- coding: utf-8 -*-
"""kanit/ altındaki metin dosyalarında IP takma adı tuzunu (IP_TUZ, .env) <IP_TUZ> ile değiştirir.

Spark bir sorgu hatayla ölünce mantıksal planı günlüğe döker; planda maskeleme ifadesinin tuzu da görünür
(sha2(concat(ip, tuz))). Tuz depoya girerse takma adlar geri çözülebilir (KVKK, rapor §5) — bu yüzden her deney
zincirinin sonunda ve commit'ten önce çalıştırılır. Ana makinede çalışır:  python3 deney/tuz_gizle.py
"""
import os, sys

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
tuz = next((s.split("=", 1)[1].strip() for s in open(os.path.join(KOK, ".env")) if s.startswith("IP_TUZ=")), "")
if not tuz:
    sys.exit("ℹ️  .env'de IP_TUZ yok — yapılacak bir şey yok")
n = 0
for kok, _, dosyalar in os.walk(os.path.join(KOK, "kanit")):
    for ad in dosyalar:
        yol = os.path.join(kok, ad)
        try:
            metin = open(yol, encoding="utf-8").read()
        except (UnicodeDecodeError, OSError):
            continue                                   # ikili dosya (png vb.)
        if tuz in metin:
            open(yol, "w", encoding="utf-8").write(metin.replace(tuz, "<IP_TUZ>"))
            n += 1
            print(f"maskelendi: {os.path.relpath(yol, KOK)}")
print(f"✓ tuz {n} dosyada maskelendi" if n else "✓ kanit/'te tuz yok")
