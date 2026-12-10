# -*- coding: utf-8 -*-
"""Spark dışındaki (Python) tüketiciler için aynı temizleme / maskeleme kuralları.

is/log_ortak.py'deki Spark ifadelerinin birebir Python karşılığıdır. İkisinin aynı sonucu verdiği
servis/es_indeksle.py --dogrula ile denetlenir (aynı olay iki yolda aynı ip_takma / rota'yı almalı).
"""
import hashlib, re
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

_ID = re.compile(r"/[0-9]+(/|$)")
_BOT = re.compile(r"bot|curl|spider|crawl")
_TR = ZoneInfo("Europe/Istanbul")
KARANTINA_ALANLARI = ["olay_zamani", "durum", "yol", "sure_ms"]


def rota(yol):
    return _ID.sub(lambda m: "/:id" + m.group(1), yol) if yol is not None else None


def ip_takma(ip, tuz):
    return hashlib.sha256((tuz + ip).encode("utf-8")).hexdigest()[:16] if ip else None


def ip_maske(ip):
    return re.sub(r"\.[0-9]+$", ".0", ip) if ip else None


def donustur(o, tuz):
    """Üreticinin bir olayını (sözlük) ES belgesine çevirir. Karantinalık kayıt için None döner."""
    if any(o.get(a) is None for a in KARANTINA_ALANLARI):
        return None
    an = datetime.fromisoformat(o["olay_zamani"].replace("Z", "+00:00"))
    ajan = o.get("ajan")
    return {
        "olay_zamani": o["olay_zamani"],
        "ip": ip_maske(o.get("ip")), "ip_takma": ip_takma(o.get("ip"), tuz),
        "yontem": o.get("yontem") or "(bilinmiyor)",
        "yol": o["yol"], "rota": rota(o["yol"]),
        "durum": o["durum"], "durum_sinifi": f"{o['durum'] // 100}xx",
        "bayt": o.get("bayt"), "sure_ms": o["sure_ms"],
        "ajan": ajan or "(bilinmiyor)",
        "bot": None if ajan is None else bool(_BOT.search(ajan.lower())),
        "saat_tr": an.astimezone(_TR).hour,
    }


def gunluk_indeks(olay_zamani):
    return "web-loglari-" + olay_zamani[:10].replace("-", ".")
