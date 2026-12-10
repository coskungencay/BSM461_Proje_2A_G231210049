#!/usr/bin/env bash
# Z5 — Spark UI ekran görüntüleri (iş çalışırken; toplu işi --ui-bekle ile başlatın):
#   docker compose exec spark spark-submit is/toplu_is.py --ilk 13 --ui-bekle 180 &
#   deney/spark_ui.sh
# Çıktı: kanit/spark-ui-isler.png, kanit/spark-ui-asamalar.png, kanit/spark-ui-asama-<id>.png (görev süresi dağılımı)
set -euo pipefail
cd "$(dirname "$0")/.."
CHROME=${CHROME:-"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"}
UI=http://localhost:4040
PROFIL=$(mktemp -d)   # geçici Chrome profili; çıkışta silinir (Caches altında scoped_dir birikmesin)
trap 'rm -rf "$PROFIL"' EXIT
until curl -sf "$UI/api/v1/applications" >/dev/null; do sleep 2; done
APP=$(curl -s "$UI/api/v1/applications" | python3 -c "import json,sys;print(json.load(sys.stdin)[0]['id'])")
cek() { "$CHROME" --headless=new --user-data-dir="$PROFIL" --disable-gpu --hide-scrollbars --window-size="$3" --virtual-time-budget=4000 \
          --screenshot="$2" "$1" 2>/dev/null; echo "✓ $2"; }
cek "$UI/jobs/" kanit/spark-ui-isler.png 1600,1100
cek "$UI/stages/" kanit/spark-ui-asamalar.png 1600,1400
# en çok çalışma süresi olan (shuffle'lı) aşama: görev süresi dağılımı ve olay zaman çizelgesi
ID=$(curl -s "$UI/api/v1/applications/$APP/stages?status=complete" | python3 -c "
import json,sys
s=json.load(sys.stdin)
s=[x for x in s if x['numTasks']>1]
print(max(s,key=lambda x:x['executorRunTime'])['stageId'])")
cek "$UI/stages/stage/?id=$ID&attempt=0&task.sort=Duration&task.desc=true" "kanit/spark-ui-asama-$ID.png" 1600,2300
curl -s "$UI/api/v1/applications/$APP/stages/$ID/0/taskSummary?quantiles=0.0,0.25,0.5,0.75,1.0" \
  | python3 -c "
import json,sys
d=json.load(sys.stdin); q=d['executorRunTime']
print('aşama $ID görev süresi (ms) min/p25/medyan/p75/max:', [round(x) for x in q])" | tee "kanit/spark-ui-asama-$ID.txt"
