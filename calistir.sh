#!/usr/bin/env bash
# BSM461 · Şablon 1 (web sunucu logları) · grup G231210049 — hattı sıfırdan ayağa kaldırır.
#
#   ./calistir.sh kur       altyapı: bütün kapsayıcılar + doğrulama + Kafka konusu + ES şablonları
#   ./calistir.sh veri      senaryo kartı (kanit/senaryo.txt) + 14 günlük 3 M olay → s3://ham/log/
#   ./calistir.sh toplu     toplu hat: Delta sürüm 0 (13 gün) + sürüm 1 (yeni gün) + grafikler + MongoDB
#   ./calistir.sh arama     geçmiş logları Elasticsearch'e indeksler + arama/toplama sorguları + Kibana panosu
#   ./calistir.sh akis      canlı hat: üretici + Spark akış işi + ES indeksleyici (Ctrl+C ile durur)
#   ./calistir.sh demo      sunumdaki canlı gösterim: akis ile aynı hat, ayrı etiketle (kanit/ ve üretim koşusu değişmez)
#   ./calistir.sh olcumler  Z2–Z5, Z7 ölçümleri (biçim, bölümleme, performans, Delta)  ~15 dk
#   ./calistir.sh deneyler  Z8 / Z11 deneyleri + üretim akışı (Kibana görüntüsü, Mongo ölçümü) ~95 dk
#   ./calistir.sh hepsi     kur + veri + toplu + arama (akış ve deneyler ayrı çalıştırılır)
#
# Windows (PowerShell): bash yok — README.md'deki komutları sırayla çalıştırın (bu betik yalnızca onları sıralar).
set -euo pipefail
cd "$(dirname "$0")"
GRUP=G231210049
SABLON=log
DC="docker compose --profile arama --profile pano --profile servis"

kur() {
  # IP takma adı tuzu: bir kez rastgele üretilir, .env'de kalır (.gitignore), depoya girmez
  [ -f .env ] || { echo "IP_TUZ=$(python3 -c 'import secrets;print(secrets.token_hex(16))')" > .env; echo "→ .env oluşturuldu (IP_TUZ)"; }
  $DC up -d --build
  echo "→ Elasticsearch bekleniyor"
  until docker compose exec -T araclar python -c "import urllib.request;urllib.request.urlopen('http://elasticsearch:9200/_cluster/health?wait_for_status=yellow&timeout=5s')" 2>/dev/null; do sleep 3; done
  ./dogrula.sh --tam | tee kanit/ortam.txt
  docker compose exec -T araclar python servis/kafka_konu.py --kur
  docker compose exec -T araclar python servis/es_kur.py
}

veri() {
  docker compose exec -T araclar python araclar/senaryo.py --grup $GRUP --sablon $SABLON | tee kanit/senaryo.txt
  docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon $SABLON --toplu 3000000 --gun 14 \
      | tee kanit/toplu-uretim.log
}

toplu() {
  # Delta sürüm 0: ilk 13 gün · sürüm 1: 14. gün "yeni gün" olarak eklenir (replaceWhere, idempotent)
  docker compose exec -T spark spark-submit is/toplu_is.py --ilk 13 --mongo-yok | tee kanit/toplu-is-ilk13.log
  son=$(docker compose exec -T araclar python -c "
import boto3;s=boto3.client('s3',endpoint_url='http://s3:8333',aws_access_key_id='bsm461',aws_secret_access_key='bsm461-gizli',region_name='us-east-1')
print(sorted({o['Key'].split('/')[1] for o in s.list_objects_v2(Bucket='ham',Prefix='log/')['Contents']})[-1].split('=')[1])")
  docker compose exec -T spark spark-submit is/toplu_is.py --gun "$son" | tee kanit/toplu-is-yeni-gun.log
  docker compose exec -T spark spark-submit is/delta_deneyi.py --adim gecmis
  docker compose exec -T araclar python analiz/grafikler.py
}

arama() {
  docker compose exec -T araclar python servis/es_indeksle.py --parquet
  docker compose exec -T araclar python servis/es_sorgu.py
  docker compose exec -T araclar python servis/kibana_kur.py || echo "⚠️ Kibana panosu kurulamadı (isteğe bağlı)"
}

akis() {
  echo "Üç terminal açın (ya da bu betik hepsini arka planda başlatır; Ctrl+C hepsini durdurur):"
  docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon $SABLON --hiz 50 > kanit/akis-uretici.log 2>&1 &
  docker compose exec -T araclar python servis/es_indeksle.py --kafka > kanit/akis-es-indeksleyici.log 2>&1 &
  trap 'docker compose exec -T araclar python deney/durdur.py uretici.py; docker compose exec -T araclar python deney/durdur.py es_indeksle.py; docker compose exec -T spark pkill -INT -f akis_is.py' INT
  docker compose exec -T spark spark-submit is/akis_is.py
}

demo() {
  # Sunumun canlı gösterimi. Akış işi "demo" etiketiyle kendi checkpoint'i, bronz tablosu ve Mongo koleksiyonlarıyla
  # (alarm_5xx_demo, yavas_rota_demo) çalışır; ES indeksleyici ayrı tüketici grubuyla okur. Konu boşaltılır: pano
  # yalnızca bu gösterimin olaylarını gösterir. Günlükler kanit/ yerine geçici klasöre yazılır.
  G="${TMPDIR:-/tmp}/bsm461-demo"; mkdir -p "$G"
  docker compose exec -T araclar python servis/kafka_konu.py --kur > "$G/konu.log" 2>&1
  docker compose exec -T araclar python servis/kibana_kur.py > "$G/kibana.log" 2>&1 || true
  docker compose exec -T araclar python araclar/uretici.py --grup $GRUP --sablon $SABLON --hiz 50 > "$G/uretici.log" 2>&1 &
  docker compose exec -T araclar python servis/es_indeksle.py --kafka --grup-adi es-demo > "$G/es-indeksleyici.log" 2>&1 &
  trap 'docker compose exec -T araclar python deney/durdur.py uretici.py; docker compose exec -T araclar python deney/durdur.py es_indeksle.py; docker compose exec -T spark pkill -INT -f akis_is.py' INT
  echo "→ Kibana: http://localhost:5601/app/dashboards#/view/bsm461-log-pano?_g=(time:(from:now-15m,to:now),refreshInterval:(pause:!f,value:10000))"
  echo "→ Spark UI: http://localhost:4040   · günlükler: $G   · durdurmak: Ctrl+C"
  docker compose exec -T spark spark-submit is/akis_is.py --etiket demo --sifirla
}

olcumler() {
  docker compose exec -T spark spark-submit is/olcum_bicim.py
  docker compose exec -T spark spark-submit is/olcum_bolum.py
  docker compose exec -T spark spark-submit is/olcum_performans.py
  docker compose exec -T spark spark-submit is/delta_deneyi.py --adim kvkk-sil
  docker compose exec -T spark spark-submit is/delta_deneyi.py --adim gecmis
  deney/atomik_yazma.sh
}

deneyler() {
  # watermark, yeniden başlatma, K4 saat kayması, K1 Kafka 60 s ve 360 s, K2 tepe yük, sonda üretim akışı
  deney/hepsi.sh
}

case "${1:-}" in
  kur|veri|toplu|arama|akis|demo|olcumler|deneyler) "$1" ;;
  hepsi) kur; veri; toplu; arama ;;
  *) sed -n '2,15p' "$0"; exit 1 ;;
esac
