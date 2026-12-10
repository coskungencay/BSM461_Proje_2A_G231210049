# BSM461 Dönem Projesi · Şablon 1 — Web sunucu log analizi ve pano

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş · 2026-2027 Güz · Dr. Öğr. Üyesi Sümeyye Kaynak |
| Şube | 2A |
| Grup kodu | **G231210049** (üyelerin en küçük öğrenci numarası) |
| Üyeler | İsmail Hakkı Uludağ (G231210049) · Süleyman Gencay Coşkun (G231210073) |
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

Başlangıç kitiyle aynı: Docker Desktop (Docker'a **en az 7 GB bellek** — Elasticsearch ve Kibana açık). Kitin kendi
belgesi: [`KIT_README.md`](KIT_README.md).

Disk — bizim makinede ölçtüğümüz (`docker system df -v`): yedi imaj diskte **8,6 GB** (indirilen sıkıştırılmış boyut
2,5 GB); veri birimleri bütün ölçümler ve deneylerden sonra **2,5 GB** (Kafka 1,2 · ES 0,5 · S3 0,45 · Mongo 0,3);
Spark kütüphane önbelleği **0,7 GB**; deneyler sırasında Spark kapsayıcısının geçici dosyaları birkaç GB'a çıkabiliyor.
**En az 15 GB boş disk** ayırın. 16 GB RAM'li makinemizde macOS swap'ı 20 GB'a çıktı ve diski doldurdu
(rapor §11, K3): deneyleri çalıştırırken öteki uygulamaları kapatın.

## 2. Sıfırdan çalıştırma

macOS / Linux / WSL / Git Bash:

```bash
git clone https://github.com/coskungencay/BSM461_Proje_2A_G231210049.git
cd BSM461_Proje_2A_G231210049
./calistir.sh kur        # .env (IP tuzu) + kapsayıcılar + dogrula.sh --tam + Kafka konusu (6 bölüm) + ES şablonları
./calistir.sh veri       # senaryo kartı + 14 günlük 3.000.000 olay → s3://ham/log/
./calistir.sh toplu      # toplu hat: Delta sürüm 0 (13 gün) + sürüm 1 (yeni gün) + grafikler + MongoDB
./calistir.sh arama      # geçmiş loglar → Elasticsearch, arama/toplama sorguları, Kibana panosu
./calistir.sh akis       # CANLI: üretici + Spark akış işi + ES indeksleyici (Ctrl+C ile durur)
```

Sunumdaki canlı gösterim için `./calistir.sh demo`: aynı canlı hat, ayrı etiketle (`demo`) — Kafka konusu boşaltılır,
üretim koşusunun checkpoint'i, MongoDB koleksiyonları ve `kanit/` dosyaları değişmez. Pano son 15 dakikayla açılır:
<http://localhost:5601/app/dashboards#/view/bsm461-log-pano?_g=(time:(from:now-15m,to:now))>.

Açılan arayüzler: Kibana panosu <http://localhost:5601/app/dashboards#/view/bsm461-log-pano> ·
Spark UI <http://localhost:4040> (iş çalışırken) · Elasticsearch <http://localhost:9200> · MongoDB `mongodb://localhost:27017` (veritabanı `log_servis`).

Ölçümleri ve deneyleri yeniden üretmek için (raporun sayıları bunlardan gelir; her betik sonucunu
`kanit/olcumler.csv`'ye ekler, rapor `python3 rapor/olustur.py && rapor/pdf.sh` ile yeniden üretilir):

```bash
./calistir.sh olcumler   # Z2 biçim/kodek · Z3 sıcak nokta · Z4 küçük dosya · Z5 broadcast↔sort-merge · Z7 Delta + atomik yazma
./calistir.sh deneyler   # deney/hepsi.sh: Z8 watermark + yeniden başlatma · Z11 saat kayması, Kafka 60 s/360 s
                         #   (+ çare: sabırlı akış işi), tepe yük 50→6.000/s (+ 3 üreticiyle 12.000/s)
                         #   · sonda üretim akışı (deney/uretim_akisi.sh): Kibana görüntüsü, Mongo p50/p99, uyarı tazeliği
```

### Windows PowerShell (bash olmadan) — aynı adımlar tek tek

```powershell
"IP_TUZ=" + [guid]::NewGuid().ToString("N") | Set-Content -Encoding ascii .env   # bir kez: IP takma adı tuzu (depoya girmez)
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
| `docker-compose.yml` (s3 sağlık denetimi) | `localhost` → `127.0.0.1` | Bizim makinede (Docker Desktop 27.5) kapsayıcı içinde `localhost` önce `::1`'e çözülüyor, SeaweedFS yalnızca IPv4'te dinliyor: kitin denetimi hiç geçmiyor, `spark`/`araclar` başlamıyordu |
| `docker-compose.yml` (`spark`, `araclar`) | `IP_TUZ: ${IP_TUZ:-}` ortam değişkeni | IP takma adının tuzu `.env` dosyasından gelir (`calistir.sh kur` rastgele üretir, `.gitignore`'da): tuz depoya girmez, bütün işler aynı tuzu kullanır |
| `docker-compose.yml` (elasticsearch) | `ingest.geoip.downloader.enabled: false` | ES arka planda GeoIP veritabanı indirmeye çalışıyordu (kullanmıyoruz): ölçüm sırasında gereksiz yük ve ağ trafiği |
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
│   ├── dogrula_akis.py       Z8/Z11 Kafka ↔ bronz ↔ MongoDB sayım denetimi (kayıp / çift sayım)
│   └── tazelik_olcum.py      Z8/Z11 olay başına uyarı tazeliği: Kafka zaman damgası → onu işleyen A1 yığınının bitişi
├── servis/                Kafka konusu, Elasticsearch (şablon, indeksleyici, sorgular), Kibana panosu, MongoDB ölçümü
├── analiz/                grafikler ve uyarı eşiği (analiz/veri/*.csv: toplu işin küçültülmüş çıktıları)
├── deney/                 Z7/Z8/Z11 deney betikleri (atomik yazma, watermark, yeniden başlatma, kırılmalar; hepsi.sh sırayla)
├── rapor/                 rapor kaynağı: rapor.src.html + mimari.svg → olustur.py (sayıları olcumler.csv'den doldurur) → pdf.sh
├── sunum/                 sunum kaynağı (aynı yer tutucularla)
├── teslim/                üretilmiş PDF'ler (rapor ve sunum)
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
