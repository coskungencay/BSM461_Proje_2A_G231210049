# BSM461 Dönem Projesi · Şablon 1 — Web sunucu log analizi ve pano

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş · 2026-2027 Güz · Dr. Öğr. Üyesi Sümeyye Kaynak |
| Şube | 2A |
| Grup kodu | **G231210049** (üyelerin en küçük öğrenci numarası) |
| Üyeler | G231210049 · G231210073 |
| Şablon | 1 — Web sunucu log analizi ve pano (`--sablon log`) |
| Senaryo kartı | [`kanit/senaryo.txt`](kanit/senaryo.txt) — 1.500 istek/s, tepe ×8, uyarı ≤ 30 s, %15 geç (≤ 30 dk), kayıp ≤ %1, 30 gün, servis p99 ≤ 50 ms |

Bir e-ticaret sitesinin web sunucu loglarını uçtan uca işleyen hat: hataları ve yavaş istekleri **gerçek zamanlı**
yakalar (Kafka → Spark Structured Streaming → MongoDB / Elasticsearch), geçmişe dönük **toplu analiz** yapar
(S3 → Spark → Parquet / Delta Lake) ve logları **aranabilir** kılar (Elasticsearch + Kibana).

```
[uretici.py]──▶[Kafka web-loglari · 6 bölüm]──▶[Spark Structured Streaming]──▶[MongoDB: alarm_5xx, yavas_rota]──▶[Kibana / servis]
     │                     │                       │  bronz → Delta (tam bir kez)          ▲
     │                     └──▶[ES indeksleyici]──▶[Elasticsearch web-loglari-*]──────────┘
     └──▶[S3 ham/log/tarih=…/ JSON]──▶[Spark toplu: temizle·maskele·join]──▶[Parquet + Delta]──▶[MongoDB toplu_*]
```

Raporun tamamı: SABIS'teki `BSM461_Proje_2A_G231210049.pdf`. Bütün ölçümler: [`kanit/olcumler.csv`](kanit/olcumler.csv).

---

## 1. Gereksinimler

Başlangıç kitiyle aynı: Docker Desktop (Docker'a **en az 7 GB bellek** — Elasticsearch ve Kibana açık), ~12 GB boş disk.
İlk kurulumda imajlar (~3 GB) ve Spark kütüphaneleri (~300 MB) indirilir. Kitin kendi belgesi: [`KIT_README.md`](KIT_README.md).

## 2. Sıfırdan çalıştırma

macOS / Linux / WSL / Git Bash:

```bash
git clone https://github.com/coskungencay/BSM461_Proje_2A_G231210049.git
cd BSM461_Proje_2A_G231210049
./calistir.sh kur        # kapsayıcılar + dogrula.sh --tam + Kafka konusu (6 bölüm) + ES indeks şablonları  (~3 dk, ilk sefer ~15 dk)
./calistir.sh veri       # senaryo kartı + 14 günlük 3.000.000 olay → s3://ham/log/                              (~1 dk)
./calistir.sh toplu      # toplu hat: Delta sürüm 0 (13 gün) + sürüm 1 (yeni gün) + grafikler + MongoDB          (~3 dk)
./calistir.sh arama      # geçmiş loglar → Elasticsearch, arama/toplama sorguları, Kibana panosu                  (~3 dk)
./calistir.sh akis       # CANLI: üretici + Spark akış işi + ES indeksleyici (Ctrl+C ile durur)
```

Açılan arayüzler: Kibana panosu <http://localhost:5601/app/dashboards#/view/bsm461-log-pano> ·
Spark UI <http://localhost:4040> (iş çalışırken) · Elasticsearch <http://localhost:9200> · MongoDB `mongodb://localhost:27017` (veritabanı `log_servis`).

Ölçümleri ve deneyleri yeniden üretmek için (raporun sayıları bunlardan gelir):

```bash
./calistir.sh olcumler   # Z2 biçim/kodek · Z3 sıcak nokta · Z4 küçük dosya · Z5 broadcast↔sort-merge · Z7 Delta + atomik yazma  (~15 dk)
./calistir.sh deneyler   # Z8 watermark deneyi + yeniden başlatma · Z11 saat kayması, Kafka kesintisi, tepe yük                (~60 dk)
```

### Windows PowerShell (bash olmadan) — aynı adımlar tek tek

```powershell
docker compose --profile arama --profile pano --profile servis up -d --build
docker compose exec araclar python araclar/dogrula.py
docker compose exec spark spark-submit is/dogrula_spark.py
docker compose exec araclar python servis/kafka_konu.py --kur
docker compose exec araclar python servis/es_kur.py
docker compose exec araclar python araclar/senaryo.py --grup G231210049 --sablon log
docker compose exec araclar python araclar/uretici.py --grup G231210049 --sablon log --toplu 3000000 --gun 14
docker compose exec spark spark-submit is/toplu_is.py                       # bütün günler (Delta tek sürüm)
docker compose exec araclar python analiz/grafikler.py
docker compose exec araclar python servis/es_indeksle.py --parquet
docker compose exec araclar python servis/es_sorgu.py
docker compose exec araclar python servis/kibana_kur.py
# canlı hat — üç ayrı terminal:
docker compose exec araclar python araclar/uretici.py --grup G231210049 --sablon log --hiz 50
docker compose exec spark spark-submit is/akis_is.py
docker compose exec araclar python servis/es_indeksle.py --kafka
```

Durdurmak: `docker compose --profile arama --profile pano --profile servis down` · bütün veriyi silmek: aynı komut `-v` ile.

## 3. Kitten ne değişti?

Kitin kendisi ilk commit'te olduğu gibi duruyor (`git show --stat HEAD~N` ile görülebilir); değişiklikler `[proje]` diye işaretli.

| Dosya | Değişiklik | Neden |
|---|---|---|
| `docker-compose.yml` | `spark` servisi `./spark/Dockerfile`'dan derlenir (kit imajı + `pymongo`) | Akış işi sonuçlarını `foreachBatch` içinde MongoDB'ye anahtarlı (upsert) yazar — idempotent yazma (Z6, Z8) |
| `araclar/Dockerfile`, `docker-compose.yml` | `matplotlib` eklendi, imaj etiketi `bsm461-araclar:proje` | Z10 grafikleri; yeni etiket eski `:2` imajının kullanılmasını önler |
| `spark-defaults.conf` | `spark.driver.memory 2g`, `spark.sql.session.timeZone UTC` | `local[*]` kipinde sürücü ve yürütücüler aynı JVM'de: 3 M satırlık tekrar ayıklama ve `persist` aynı yığını paylaşır; tarih bölümleri ve pencereler makinenin saat diliminden bağımsız olsun |
| `is/toplu_is.py`, `is/akis_iskelet.py` | iskelet yerine bizim işlerimiz (`is/toplu_is.py`, `is/akis_is.py`) | — |
| `README.md` | kitin README'si `KIT_README.md` oldu | — |

Kafka konusu üreticinin kendiliğinden açtığı 3 bölüm yerine `servis/kafka_konu.py --kur` ile **6 bölüm** ve 72 saat saklamayla kurulur (rapor §8).

## 4. Depo düzeni

```
├── calistir.sh            sıfırdan çalıştırma (kur · veri · toplu · arama · akis · olcumler · deneyler)
├── docker-compose.yml     kitten türetildi (bkz. §3)
├── hat/                   ortak Python: proje sabitleri (grup, senaryo kartı, kararlar), ölçüm kaydı, maskeleme, servis yazıcıları
├── is/                    Spark işleri
│   ├── toplu_is.py           toplu hat: ham → tekrar/kirli ayıklama → KVKK maskeleme → Parquet + Delta → join → T1/T2 → MongoDB
│   ├── akis_is.py            akış hattı: Kafka → bronz Delta (tam bir kez) · A1 5xx alarmı · A2 en yavaş rota → MongoDB + ES
│   ├── log_ortak.py          iki hattın paylaştığı şema, temizleme ve maskeleme kuralları
│   ├── olcum_bicim.py        Z2/Z4 JSON↔Parquet, kodekler, küçük dosya
│   ├── olcum_bolum.py        Z3 aday anahtarlar, sıcak nokta, bileşik anahtar/tuzlama önce-sonra, tekrar etkisi
│   ├── olcum_performans.py   Z5 broadcast ↔ sort-merge join, shuffle bölüm sayısı
│   ├── delta_deneyi.py       Z7 sürümler, zaman yolculuğu, KVKK silme, atomik yazma, VACUUM
│   ├── watermark_deneyi.py   Z8 aynı akış, 5 watermark süresi: kaç olay sayıma girmedi
│   └── dogrula_akis.py       Z8/Z11 Kafka ↔ bronz ↔ MongoDB sayım denetimi (kayıp / çift sayım)
├── servis/                Kafka konusu, Elasticsearch (şablon, indeksleyici, sorgular), Kibana panosu, MongoDB ölçümü
├── analiz/                grafikler ve uyarı eşiği (analiz/veri/*.csv: toplu işin küçültülmüş çıktıları)
├── deney/                 Z7/Z8/Z11 deney betikleri (atomik yazma, watermark, yeniden başlatma, kırılmalar)
├── spark/Dockerfile       kit Spark imajı + pymongo
├── kanit/                 ortam, senaryo kartı, explain, Spark UI, ölçümler, grafikler, deney günlükleri
└── KIT_README.md          başlangıç kitinin belgesi
```

## 5. Veri ve gizlilik

Ham veri depoda **yoktur**; `--grup G231210049` ile her seferinde aynısı üretilir. IP adresleri ham kovadan
sonraki hiçbir tabloya ve indekse girmez: son okteti atılır (`10.37.142.0`) ve kişi başına sayım için tuzlu
SHA-256 özeti (`ip_takma`) tutulur. Tuz depoya yazılmaz: `IP_TUZ` ortam değişkeni (verilmezse geliştirme tuzu
kullanılır ve uyarı basılır). Ayrıntı: rapor §10.

## 6. Yapay zekâ kullanımı

Kodun ve rapor taslağının büyük bölümü Claude Code (Anthropic) ile yazıldı; kararlar, ölçümlerin
yorumlanması ve savunma grubundur. Ayrıntılı beyan: rapor §12.
