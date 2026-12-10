# -*- coding: utf-8 -*-
"""Rapor ve sunumdaki sayıları kanit/olcumler.csv'den doldurur — raporda ölçümü olmayan sayı kalamaz.

  python3 rapor/olustur.py          # rapor/*.src.html → rapor/rapor.html, sunum/sunum.html
  rapor/pdf.sh                      # → teslim/*.pdf

Yer tutucu: {{olçüm adının tamamı|biçim}} · türetilmiş: {{hesap:ad|biçim}} (formüller HESAP sözlüğünde) — biçim: 0 (tam sayı), 1, 2 (ondalık), % (yüzde, 1 ondalık), b (binlik ayraçlı tam sayı)
Aynı ölçüm birden çok kez yapıldıysa EN SON satır kullanılır. Bulunamayan yer tutucu → hata (rapor üretilmez).
"""
import csv, os, re, sys

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
olcum, tum, gecersiz_disk = {}, {}, {}
with open(os.path.join(KOK, "kanit/olcumler.csv"), encoding="utf-8") as f:
    for r in csv.DictReader(f):
        if "GEÇERSİZ" not in r["kosul"]:
            olcum[r["olcum"]] = r                 # son GEÇERLİ ölçüm kazanır
            tum.setdefault(r["olcum"], []).append(float(r["deger"]))   # bütün geçerli koşular (aralık vermek için)
        elif "disk" in r["kosul"]:                                      # K3: disk dolarken alınan (geçersiz) koşu
            gecersiz_disk[r["olcum"]] = [float(x) for x in re.search(r"\[([\d., ]+)\]", r["kosul"]).group(1).split(",")]


def bicimle(deger, b):
    try:
        x = float(deger)
    except ValueError:
        return deger
    if b == "b":
        return f"{x:,.0f}".replace(",", ".")
    if b == "%":
        return f"%{x:.1f}".replace(".", ",")
    n = int(b) if b.isdigit() else 2
    s = f"{x:,.{n}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


eksik = []


def o(ad):
    """Hesaplarda kullanılan ölçüm değeri (bulunamazsa KeyError → yer tutucu eksik sayılır)."""
    return float(olcum[ad]["deger"])


# Türetilmiş değerler: yalnızca ölçümlerden ve senaryo kartından (kanit/senaryo.txt) hesaplanır; formül burada açık.
KART_HIZ, KART_TEPE, KART_GUN = 1500, 8, 30           # olay/s · tepe çarpanı · saklama günü (senaryo kartı)
HESAP = {
    "gunluk_tepe_min":     lambda: min(float(v["deger"]) for k, v in olcum.items() if k.startswith("günün en yüksek saatlik 5xx oranı")),
    "gunluk_tepe_max":     lambda: max(float(v["deger"]) for k, v in olcum.items() if k.startswith("günün en yüksek saatlik 5xx oranı")),
    "kafka_en_dolu_hiz":   lambda: KART_HIZ / 6 * o("Kafka 6 bölüm, anahtar=ip: en dolu ÷ ortalama"),
    "kafka_en_dolu_tepe":  lambda: KART_HIZ * KART_TEPE / 6 * o("Kafka 6 bölüm, anahtar=ip: en dolu ÷ ortalama"),
    "kafka_72s_gb":        lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 3600 * 72 / 1e9,
    "wm_alt_sinir_dk":     lambda: 30 - 0.01 / 0.15 * (30 - 0.5),   # kayıp ≈ 0,15 × (30 − W) / 29,5 ≤ 0,01 (gecikme ~ U(0,5; 30) dk)
    "olay_bayt":           lambda: o("olay başına ortalama ham JSON boyutu"),
    "gunluk_olay":         lambda: KART_HIZ * 86400,
    "gunluk_ham_gb":       lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 / 1e9,
    "saklanan_ham_gb":     lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 * KART_GUN / 1e9,
    "saklanan_pq_gb":      lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 * KART_GUN / 1e9
                                   / o("JSON ÷ Parquet boyut oranı (aynı içerik)"),
    "tepe_hiz":            lambda: KART_HIZ * KART_TEPE,
    "tepe_mb_s":           lambda: KART_HIZ * KART_TEPE * o("olay başına ortalama ham JSON boyutu") / 1e6,
    "ort_mb_s":            lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") / 1e6,
    "es_tepe_pay":         lambda: 100 * KART_HIZ * KART_TEPE / o("ES indeksleme hızı"),
    "es_belge_bayt":       lambda: o("ES web-loglari-* toplam boyut") * 1e6 / o("ES'teki log belgesi"),
    "es_gun_gb":           lambda: o("ES web-loglari-* toplam boyut") / o("ES'teki log belgesi") * KART_HIZ * 86400 / 1e3,
    "es_30gun_tb":         lambda: o("ES web-loglari-* toplam boyut") / o("ES'teki log belgesi")
                                   * KART_HIZ * 86400 * KART_GUN / 1e6,
    "es_dugum_10x":        lambda: 10 * KART_HIZ * KART_TEPE / o("ES indeksleme hızı"),
    "es_dugum_100x":       lambda: 100 * KART_HIZ * KART_TEPE / o("ES indeksleme hızı"),
    "saklanan_ham_10x_tb": lambda: 10 * KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 * KART_GUN / 1e12,
    "saklanan_ham_100x_tb":lambda: 100 * KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 * KART_GUN / 1e12,
    # kodek kararı: aynı temiz tablonun kodeklere göre boyutu, kartın 30 günlük hacmine ölçeklenmiş
    "zstd_snappy_tasarruf":lambda: 100 * (1 - o("Parquet boyutu · zstd") / o("Parquet boyutu · snappy")),
    "saklanan_pq_snappy_gb":lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 * KART_GUN / 1e9
                                   * o("Parquet boyutu · snappy") / o("ham JSON toplam boyut"),
    "saklanan_pq_zstd_gb": lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 * KART_GUN / 1e9
                                   * o("Parquet boyutu · zstd") / o("ham JSON toplam boyut"),
    "gzip_zstd_okuma_cpu": lambda: 100 * (o("Parquet okuma CPU süresi · gzip") / o("Parquet okuma CPU süresi · zstd") - 1),
    "list_cok_min":        lambda: min(tum["özyinelemeli LIST süresi (yeniden dağıtmadan)"]),
    "list_cok_max":        lambda: max(tum["özyinelemeli LIST süresi (yeniden dağıtmadan)"]),
    "list_az_min":         lambda: min(tum["özyinelemeli LIST süresi (repartition ile)"]),
    "list_az_max":         lambda: max(tum["özyinelemeli LIST süresi (repartition ile)"]),
    "list_kosu":           lambda: len(tum["özyinelemeli LIST süresi (repartition ile)"]),
    "gunluk_pq_gb":        lambda: KART_HIZ * o("olay başına ortalama ham JSON boyutu") * 86400 / 1e9
                                   / o("JSON ÷ Parquet boyut oranı"),
}


def kosuldan(ad, desen):
    """Ölçümün koşul metnindeki bir sayıyı döndürür (ör. 'klasörde 43 dosya')."""
    m = re.search(desen, olcum[ad]["kosul"])
    if not m:
        raise KeyError(f"{ad} koşulunda '{desen}' yok")
    return float(m.group(1))


for _s, _ad in [("S1", "S1 son pencerenin 5xx oranı ve alarm durumu"), ("S2", "S2 son pencerede en yavaş 5 rota"),
                ("S3", "S3 bir rotanın son 24 saatlik p95 geçmişi"), ("S4", "S4 bir günün saatlik trafik profili (toplu)"),
                ("S5", "S5 en çok 5xx üreten 5 rota (toplu)")]:
    # explain() ile ölçülen kazanan plan (mongo_olcum.py p99 satırının koşulunda) — ör. LIMIT→FETCH→IXSCAN
    HESAP[f"plan_{_s}"] = (lambda ad=_ad: re.search(r"plan (\S+)", olcum[f"{ad} · p99"]["kosul"]).group(1)
                           .replace("→", " → "))

for _k in [60, 360]:
    HESAP[f"k1_gonderilen_{_k}"] = (lambda k=_k: kosuldan(f"[Kafka {k} s kapalı] farklı mesaj (üretici tekrarı ayıklanmış)",
                                                         r"'gönderilen' (\d+)"))
    HESAP[f"k1_kayip_orani_{_k}"] = (lambda k=_k: 100 * o(f"[Kafka {k} s kapalı] üretici gönderilen − farklı mesaj")
                                     / kosuldan(f"[Kafka {k} s kapalı] farklı mesaj (üretici tekrarı ayıklanmış)", r"'gönderilen' (\d+)"))
    HESAP[f"k1_durdu_{_k}"] = (lambda k=_k: "evet — checkpoint'ten yeniden başlatıldı"
                               if o(f"Kafka {k} s kapalı: akış işi kesintide durdu mu") else "hayır — bekleyip devam etti")

HESAP.update({
    # K6: kararlı durumda tekrar ayıklama durumu ≈ hız × watermark (kart: 1.500 olay/s × 1.800 s); satır başına bayt ölçüldü
    "k6_kart_satir": lambda: KART_HIZ * 30 * 60,
    "k6_kart_tepe_satir": lambda: KART_HIZ * KART_TEPE * 30 * 60,
    # satır başına bayt BÜYÜK durumdan (tepe yük deneyi, ~1 milyon satır): küçük durumda RocksDB'nin sabit tamponları şişirir
    "k6_bayt_satir": lambda: o("durum deposu [a1_k2]: satır başına bellek"),
    "k6_kart_mb":    lambda: KART_HIZ * 30 * 60 * o("durum deposu [a1_k2]: satır başına bellek") / 1e6,
    "k6_kart_tepe_mb": lambda: KART_HIZ * KART_TEPE * 30 * 60 * o("durum deposu [a1_k2]: satır başına bellek") / 1e6,
    "k6_a2_tepe_mb": lambda: KART_HIZ * KART_TEPE * 30 * 60 * o("durum deposu [a2_k2]: satır başına bellek") / 1e6,
})

HESAP.update({f"k1_tekrar_{_k}": (lambda k=_k: o(f"[Kafka {k} s kapalı] Kafka'daki kayıt")
                                            - o(f"[Kafka {k} s kapalı] farklı mesaj (üretici tekrarı ayıklanmış)"))
              for _k in (60, 360)})


HESAP.update({
    "k1_kayip_sn_360":  lambda: o("[Kafka 360 s kapalı] üretici gönderilen − farklı mesaj") / 50,   # üretici hızı 50 olay/s
    "k1_sabir_yargi":   lambda: ("iş durmadı, Kafka dönünce biriken "
                                 + bicimle(o("Kafka 60 s kapalı, sabır 30: kesintiden sonraki ilk yığın"), "b")
                                 + " olayı tek yığında işleyip devam etti"
                                 if o("Kafka 60 s kapalı, sabır 30: akış işinin ölmesine kadar geçen süre") < 0 else
                                 "iş yine " + bicimle(o("Kafka 60 s kapalı, sabır 30: akış işinin ölmesine kadar geçen süre"), "0")
                                 + " s'de durdu"),
    "k1_sabir_kisa":    lambda: ("iş ayakta kaldı, kayıp " + bicimle(o("[Kafka 60 s kapalı, sabır 30] üretici gönderilen − farklı mesaj"), "0")
                                 if o("Kafka 60 s kapalı, sabır 30: akış işinin ölmesine kadar geçen süre") < 0 else "iş yine öldü"),
    "k2_6000_pay":      lambda: 30 - o("tepe yük 6000/s: olay başına uyarı tazeliği p99"),
    "k2_kart_ek":       lambda: 100 * (KART_HIZ * KART_TEPE / o("tepe yük 12000/s: A1 işleme hızı (medyan)") - 1),
    "kuyruk_dolma_s":   lambda: 100_000 / (KART_HIZ * KART_TEPE),   # librdkafka queue.buffering.max.messages varsayılanı
})


def _k2_en_yuksek():
    """K2'de ulaşılan en yüksek gerçekleşen hız ve o adımın hedefi."""
    adim = [(float(v["deger"]), re.search(r"tepe yük (\d+)/s", k).group(1)) for k, v in olcum.items()
            if re.fullmatch(r"tepe yük \d+/s: gerçekleşen üretici hızı", k)]
    if not adim:
        raise KeyError("tepe yük …/s: gerçekleşen üretici hızı")
    return max(adim)


HESAP.update({
    "k2_en_yuksek_hiz": lambda: _k2_en_yuksek()[0],
    "k2_en_yuksek_p99": lambda: o(f"tepe yük {_k2_en_yuksek()[1]}/s: olay başına uyarı tazeliği p99"),
})


def _tazelik_yargi(ad, sinir=30):
    """Metindeki "sınırın altında/üstünde" yargısı ölçümden gelir — elle yazılmaz."""
    return (lambda: f"kartın {sinir} s sınırının altında" if o(ad) <= sinir else f"kartın {sinir} s sınırını aşıyor")


HESAP.update({
    "uretim_p99_yargi":    _tazelik_yargi("olay başına uyarı tazeliği p99 (üretim akışı)"),
    "uretim_enkotu_yargi": lambda: ("olay başına tazelik bütün akış boyunca 30 s'nin altında kaldı"
                                    if o("olay başına uyarı tazeliği en kötü (üretim akışı)") <= 30 else
                                    "olayların %" + bicimle(o("olay başına uyarı tazeliği 30 s'yi aşan olay oranı (üretim akışı)"), "2")
                                    + " kadarında tazelik 30 s'yi aştı"),
    # Şekil 8.2 son hâli gösterir; günlükteki geçici alarmlar (pencere dolmadan yazılan) deney/gecici_alarm_ozet.py'den
    "uretim_alarm_cumle":  lambda: (("Son hâlinde %.0f pencerenin hiçbiri eşiğin üstünde değil" % HESAP["uretim_a1_pencere"]()
                                     if o("üretim akışında alarm veren pencere") == 0 else
                                     "Son hâlinde %.0f pencereden %.0f tanesi eşiğin üstünde"
                                     % (HESAP["uretim_a1_pencere"](), o("üretim akışında alarm veren pencere")))
                                    + (", ama %.0f pencere daha dolmadan geçici alarm verdi (aşağıda)"
                                       % o("üretim akışı: geçici alarm veren pencere")
                                       if o("üretim akışı: geçici alarm veren pencere") > 0 else "")),
    "uretim_tazelik_n":    lambda: float(olcum["olay başına uyarı tazeliği p50 (üretim akışı)"]["tekrar"]),
})


def _yb():
    """Yeniden başlatma deneyi: kesinti süresi ve ilk yığın (kanit/akis/ilerleme_yb.jsonl)."""
    import json
    from datetime import datetime
    k = [json.loads(x) for x in open(os.path.join(KOK, "kanit/akis/ilerleme_yb.jsonl"), encoding="utf-8")]
    k = sorted((r for r in k if r["girdi"] and r["sorgu"].startswith("a1")), key=lambda r: r["yigin"])
    z = lambda r: datetime.fromisoformat(r["zaman"].replace("Z", ""))
    bosluk = max(range(1, len(k)), key=lambda i: (z(k[i]) - z(k[i - 1])).total_seconds())
    return (z(k[bosluk]) - z(k[bosluk - 1])).total_seconds(), k[bosluk]["girdi"]


HESAP.update({
    "yb_kapali_s":   lambda: _yb()[0],
    "yb_ilk_yigin":  lambda: _yb()[1],
    "yb_pencere":    lambda: kosuldan("[yeniden başlatma (SIGKILL)] A1 penceresi: MongoDB ≠ bronzdan yeniden hesap", r"(\d+) ortak"),
})

HESAP.update({
    "a1_checkpoint_s": lambda: o("yığın süresi kırılımı [a1] walCommit · medyan") + o("yığın süresi kırılımı [a1] commitOffsets · medyan"),
    "uretim_a1_pencere": lambda: kosuldan("üretim akışında alarm veren pencere", r"(\d+) pencere içinde"),
})

HESAP.update({
    "k3_okuma_min":  lambda: min(gecersiz_disk["Parquet okuma+toplama süresi · zstd"]),
    "k3_okuma_max":  lambda: max(gecersiz_disk["Parquet okuma+toplama süresi · zstd"]),
    "k3_okuma_kat":  lambda: max(gecersiz_disk["Parquet okuma+toplama süresi · zstd"]) / o("Parquet okuma+toplama süresi · zstd"),
    "k3_yazma_min":  lambda: min(gecersiz_disk["Parquet yazma süresi · zstd"]),
    "k3_yazma_max":  lambda: max(gecersiz_disk["Parquet yazma süresi · zstd"]),
    "k3_yazma_kat":  lambda: max(gecersiz_disk["Parquet yazma süresi · zstd"]) / o("Parquet yazma süresi · zstd"),
    "k3_swap_max":   lambda: max(tum["ana makine swap kullanımı"]),
    "k3_disk_min":   lambda: min(tum["ana makine boş disk"]),
})

HESAP.update({
    "atomik_delta_dosya":   lambda: kosuldan("yarıda kesilen yazmadan sonra okunan satır · delta", r"klasörde (\d+) dosya"),
    "atomik_delta_yetim":   lambda: kosuldan("yarıda kesilen yazmadan sonra okunan satır · delta", r"klasörde (\d+) dosya")
                                    - o("Parquet dosya sayısı (repartition(tarih) ile)"),
    "atomik_parquet_dosya": lambda: kosuldan("yarıda kesilen yazmadan sonra okunan satır · parquet", r"klasörde (\d+) dosya"),
})



def _wm_teorik(oran, w):
    # gecikme ~ U(30 s, 30 dk) olan %oran'lık geç olaylardan W dakikadan geç gelenler: oran × (1800 − 60W) / 1770
    return 100 * oran * max(0.0, (1800 - 60 * w) / 1770) if 60 * w > 30 else 100 * oran


def _wm_kayip(et, w):
    # Sayıma girmeyen OLAY oranı = (30 dk sorgusunun saydığı − W dk sorgusunun saydığı) ÷ 30 dk'nınki.
    # Spark'ın numRowsDroppedByWatermark'ı olay değil, kısmi toplanmış satır sayar (pencere × bölüm başına bir satır);
    # 30 dk sorgusunda o da 0 olduğu için 30 dk'nın saydığı = bütün temiz olaylar.
    taban = o(f"watermark deneyi [{et}] wm30dk: çıktıdaki toplam")
    return 100 * (taban - o(f"watermark deneyi [{et}] wm{w}dk: çıktıdaki toplam")) / taban


for _et, _oran in [("kart", 0.15), ("gec03", 0.3)]:
    for _w in [2, 10, 20, 28, 30]:
        HESAP[f"wm_teorik_{_et}_{_w}"] = (lambda oran=_oran, w=_w: _wm_teorik(oran, w))
        HESAP[f"wm_kayip_{_et}_{_w}"] = (lambda et=_et, w=_w: _wm_kayip(et, w))
        HESAP[f"wm_atilan_satir_{_et}_{_w}"] = (lambda et=_et, w=_w: o(f"watermark deneyi [{et}] wm{w}dk: sayıma girmeyen"))
        HESAP[f"wm_kayip_olay_{_et}_{_w}"] = (lambda et=_et, w=_w: o(f"watermark deneyi [{et}] wm30dk: çıktıdaki toplam")
                                              - o(f"watermark deneyi [{et}] wm{w}dk: çıktıdaki toplam"))
    HESAP[f"wm_girdi_{_et}"] = (lambda et=_et: kosuldan(f"watermark deneyi [{et}] wm30dk: sayıma girmeyen", r"girdi (\d+)"))
    HESAP[f"wm_karantina_{_et}"] = (lambda et=_et: kosuldan(f"watermark deneyi [{et}] wm30dk: sayıma girmeyen", r"girdi (\d+)")
                                    - o(f"watermark deneyi [{et}] wm30dk: çıktıdaki toplam"))
    HESAP[f"wm_tekrar_{_et}"] = (lambda et=_et: o(f"watermark deneyi [{et}] wm30dk: çıktıdaki toplam")
                                 - o(f"watermark deneyi [{et}] wm30dk_tekrarsiz: çıktıdaki toplam"))
    HESAP[f"wm_gonderilen_{_et}"] = (lambda et=_et: kosuldan(f"watermark deneyi [{et}] wm30dk_tekrarsiz: çıktıdaki toplam",
                                                             r"gönderdiği (\d+)"))
    HESAP[f"wm_tekrarsiz_fark_{_et}"] = (lambda et=_et: o(f"watermark deneyi [{et}] wm30dk_tekrarsiz: çıktıdaki toplam")
                                         - kosuldan(f"watermark deneyi [{et}] wm30dk_tekrarsiz: çıktıdaki toplam", r"gönderdiği (\d+)"))
    HESAP[f"wm_tekrarli_fark_{_et}"] = (lambda et=_et: o(f"watermark deneyi [{et}] wm30dk: çıktıdaki toplam")
                                        - kosuldan(f"watermark deneyi [{et}] wm30dk_tekrarsiz: çıktıdaki toplam", r"gönderdiği (\d+)"))


def degistir(m):
    ad, _, b = m.group(1).partition("|")
    ad = ad.strip()
    if ad.startswith("hesap:"):
        try:
            return bicimle(HESAP[ad[6:]](), b.strip() or "2")
        except KeyError as h:
            eksik.append(f"{ad} (gereken: {h})")
            return f"<span style='background:#fcc'>[EKSİK: {ad}]</span>"
    if ad not in olcum:
        eksik.append(ad)
        return f"<span style='background:#fcc'>[EKSİK: {ad}]</span>"
    return bicimle(olcum[ad]["deger"], b.strip() or "2")


# ── Türkçe ek uyumu: sayı CSV'den geldiği için "%19,0'e" gibi yanlış ek çıkmasın ──────────────────────────────
# Kaynakta yazılan ek türüne göre (iyelik 'i, yönelme 'e, iyelik+belirtme 'ini) sayının OKUNUŞUNUN son sözcüğüne
# göre ünlü uyumu ve kaynaştırma harfi seçilir: %62,8'i (sekiz → i), %19,0'a (sıfır → a), %0,83'ü (üç → ü), 6'sı.
BIRLER = "sıfır bir iki üç dört beş altı yedi sekiz dokuz".split()
ONLAR = " on yirmi otuz kırk elli altmış yetmiş seksen doksan".split(" ")


def son_sozcuk(sayi):
    t = sayi.replace("%", "").replace(".", "").strip()
    tam, _, ond = t.partition(",")
    rakam = ond if ond else tam                    # ondalık kısım tam sayı gibi okunur: 0,83 → "seksen üç"
    n = int(rakam or 0)
    if n == 0:
        return "sıfır"
    if n % 10:
        return BIRLER[n % 10]
    if n % 100:
        return ONLAR[(n % 100) // 10]
    if n % 1000:
        return "yüz"
    if n % 1_000_000:
        return "bin"
    return "milyon"


def ek_uyumu(sayi, ek):
    try:
        sozcuk = son_sozcuk(sayi)
    except ValueError:                              # sayı değil (ör. eksik ölçüm işareti): eki olduğu gibi bırak
        return ek
    unlu = [h for h in sozcuk if h in "aıoueiöü"][-1]
    dort = {"a": "ı", "ı": "ı", "o": "u", "u": "u", "e": "i", "i": "i", "ö": "ü", "ü": "ü"}[unlu]
    iki = "a" if unlu in "aıou" else "e"
    unluyle_biter = sozcuk[-1] in "aıoueiöü"
    if re.fullmatch(r"[ıiuü]", ek):                # iyelik (3. tekil): sekizi, altısı
        return ("s" if unluyle_biter else "") + dort
    if re.fullmatch(r"[ae]", ek):                  # yönelme: sekize, altıya
        return ("y" if unluyle_biter else "") + iki
    if re.fullmatch(r"[ıiuü]n[ıiuü]", ek):         # iyelik + belirtme: sekizini, altısını
        return ("s" if unluyle_biter else "") + dort + "n" + dort
    return ek


def yer_tutucular(metin):
    def bir(m):
        sayi = degistir(m)
        ek = m.group(2)
        return sayi + ("'" + ek_uyumu(re.sub(r"<[^>]+>", "", sayi), ek) if ek else "")
    return re.sub(r"\{\{(.+?)\}\}(?:'([a-zçğıöşü]+))?", lambda m: bir(m), metin)


def teslim_hash():
    """Kapağa `git rev-parse teslim` yazılır. Etiket henüz yoksa yer tutucu kalır (rapor yine üretilir, uyarı verilir).
    Sıra: commit → git tag teslim → git push origin teslim → olustur.py → pdf.sh. PDF etiketten SONRA üretildiği için
    depoya girmez (teslim/ .gitignore'da); SABIS'e yüklenen PDF etiketin gösterdiği commit'i taşır."""
    import subprocess
    r = subprocess.run(["git", "-C", KOK, "rev-parse", "--verify", "-q", "teslim^{commit}"], capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else "[[TESLIM_HASH]]"


for kaynak, hedef in [("rapor/rapor.src.html", "rapor/rapor.html"), ("sunum/sunum.src.html", "sunum/sunum.html")]:
    yol = os.path.join(KOK, kaynak)
    if not os.path.exists(yol):
        continue
    metin = open(yol, encoding="utf-8").read()
    cikti = yer_tutucular(metin).replace("[[TESLIM_HASH]]", teslim_hash())
    open(os.path.join(KOK, hedef), "w", encoding="utf-8").write(cikti)
    print(f"✓ {hedef}")

for hedef in ["rapor/rapor.html", "sunum/sunum.html"]:
    p = os.path.join(KOK, hedef)
    if os.path.exists(p):
        kalan = sorted(set(re.findall(r"\[\[(.+?)\]\]", open(p, encoding="utf-8").read())))
        if kalan:
            print(f"⚠️  {hedef}: doldurulacak bilgi: " + " · ".join(kalan))

if eksik:
    print("❌ ölçümü olmayan yer tutucular:\n  " + "\n  ".join(sorted(set(eksik))))
    sys.exit(1)
