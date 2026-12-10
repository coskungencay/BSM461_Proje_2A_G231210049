#!/usr/bin/env bash
# Ek A — ortam kanıtı: bütün profiller açıkken ./dogrula.sh --tam → kanit/ortam.txt ve kanit/ortam.png
# (rapora görüntü olarak girer; metin hâli de depoda).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile arama --profile pano --profile servis up -d >/dev/null 2>&1
until curl -sf "http://localhost:9200/_cluster/health?wait_for_status=yellow&timeout=5s" >/dev/null; do sleep 3; done
{ echo "$ ./dogrula.sh --tam        # $(date -u +%Y-%m-%dT%H:%M:%SZ)"; ./dogrula.sh --tam 2>&1; } \
  | sed -E 's/\x1b\[[0-9;]*m//g' > kanit/ortam.txt
python3 - <<'PY'
import html
t = open("kanit/ortam.txt", encoding="utf-8").read()
open("kanit/.ortam.html", "w", encoding="utf-8").write(
    "<!DOCTYPE html><meta charset='utf-8'><body style='margin:0;background:#1e1e1e'>"
    "<pre style='margin:0;padding:14px 18px;color:#e6e6e6;font:13px/1.35 Menlo,monospace;white-space:pre-wrap'>"
    + html.escape(t) + "</pre>")
print(f"{t.count(chr(10))} satır")
PY
satir=$(wc -l < kanit/ortam.txt)
PROFIL=$(mktemp -d); trap 'rm -rf "$PROFIL" kanit/.ortam.html' EXIT
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless=new --user-data-dir="$PROFIL" --disable-gpu \
    --hide-scrollbars --window-size=1100,$((satir * 18 + 40)) --screenshot=kanit/ortam.png "file://$PWD/kanit/.ortam.html" 2>/dev/null
echo "✓ kanit/ortam.txt · kanit/ortam.png"
