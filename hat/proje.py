# -*- coding: utf-8 -*-
"""Projenin sabitleri — grup kodu, senaryo kartı ve karardan türeyen değerler tek yerde.

Kart değerleri elle yazılmaz: kitin araclar/grup.py dosyasından grup koduyla hesaplanır
(senaryo.py'nin yazdığı kart ile aynı kaynak). Bir karar değişirse yalnızca bu dosya değişir.
"""
import os, sys

sys.path.insert(0, "/kit/araclar")
from grup import senaryo  # noqa: E402  (kitin kendi kodu)

GRUP = "G231210049"           # üyelerin en küçük öğrenci numarası (G231210049 · G231210073)
SUBE = "2A"
SABLON = "log"
KONU = "web-loglari"

KART = senaryo(GRUP, SABLON)  # hiz, tepe_carpan, uyari_suresi_s, gec_orani, gec_en_fazla_dk, kayip_siniri, saklama_gun, servis_ms

# ── S3 yerleşimi (Z4) ─────────────────────────────────────────────────────
HAM = "s3a://ham/log/"                                  # üreticinin yazdığı JSON satırları (tarih=…/)
BOYUT_IP = "s3a://ham/boyut/log/ip_bilgisi.csv"         # boyut tablosu
PARQUET = "s3a://islenmis/log/"                         # temiz, maskeli, zenginleştirilmiş olaylar (tarih=…/)
DELTA = "s3a://tablolar/log_olay"                       # aynı veri, Delta tablosu (Z7)
KARANTINA = "s3a://tablolar/log_karantina"              # kirli kayıtlar ve nedenleri (Z10)
SAATLIK = "s3a://tablolar/log_saatlik"                  # T1 sonucu
ROTA = "s3a://tablolar/log_rota"                        # T2 sonucu
KAYNAK = "s3a://tablolar/log_kaynak"                    # T2 sonucu (kurum türü × bot)
PENCERE5 = "s3a://tablolar/log_5dk_oran"                # 5 dk kayan pencere 5xx oranı (uyarı eşiği için)
AKIS_BRONZ = "s3a://tablolar/log_akis_bronz"            # akıştaki ham olaylar (tam bir kez kanıtı)
AKIS_CP = "s3a://islenmis/_checkpoint/"                 # akış checkpoint kökü

# ── Kararlar (raporda gerekçeleri) ────────────────────────────────────────
WATERMARK_DK = 30          # Z8: geç olaylar en fazla 30 dk gecikir; kayıp ≤ %1 → ≥ 28 dk (rapor §8)
TETIK_SN = 10              # Z8: uyarı 30 sn içinde; tetik 10 sn + yığın süresi
ALARM_PENCERE = "5 minutes"
ALARM_KAYMA = "1 minute"
ALARM_EN_AZ_ISTEK = 200    # küçük örneklemde oran gürültülü: pencerede en az bu kadar istek yoksa alarm verilmez
ESIK_5XX = 0.214           # A1 eşiği — 14 günlük toplu veriden ölçüldü (analiz/grafikler.py, kanit/olcumler.csv Z8):
                          # olağan 5 dk pencerelerin en yükseği %17,11 × 1,25 = %21,4 · bu eşikle pencerelerin %0,83'ü alarm
GELECEK_TOLERANS_SN = 60   # Z11: olay_zamani, Kafka'ya varış anından bu kadar ileride olamaz (saat kayması koruması)

# KVKK (Z10): IP'nin son okteti atılır (/24); kişi başına analiz için tuzlu özet tutulur.
# Tuz depoya yazılmaz; yoksa geliştirme tuzu kullanılır ve uyarı basılır.
IP_TUZ = os.environ.get("IP_TUZ", "")


def ip_tuz():
    if not IP_TUZ:
        print("⚠️  IP_TUZ ortam değişkeni yok: geliştirme tuzu kullanılıyor (üretimde gizli bir değer verin).")
        return "bsm461-gelistirme-tuzu"
    return IP_TUZ


def gizle(metin):
    """Dosyaya yazılan planlardan / günlüklerden tuzu çıkarır: Spark explain() ifadedeki sabiti olduğu gibi basar."""
    return metin.replace(IP_TUZ, "<IP_TUZ>") if IP_TUZ else metin
