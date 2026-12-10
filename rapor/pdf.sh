#!/usr/bin/env bash
# rapor/rapor.html → BSM461_Proje_2A_G231210049.pdf · sunum/sunum.html → …_sunum.pdf (headless Chrome)
set -euo pipefail
cd "$(dirname "$0")/.."
CHROME=${CHROME:-"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"}
[ -x "$CHROME" ] || CHROME=$(command -v google-chrome || command -v chromium)
PROFIL=$(mktemp -d)   # geçici Chrome profili; çıkışta silinir
trap 'rm -rf "$PROFIL"' EXIT
pdf() {
  "$CHROME" --headless=new --user-data-dir="$PROFIL" --disable-gpu --no-pdf-header-footer --virtual-time-budget=10000 \
    --print-to-pdf="$2" "file://$PWD/$1" 2>/dev/null
  echo "✓ $2 ($(du -h "$2" | cut -f1))"
}
mkdir -p teslim
[ -f rapor/rapor.html ] && pdf rapor/rapor.html teslim/BSM461_Proje_2A_G231210049.pdf
[ -f sunum/sunum.html ] && pdf sunum/sunum.html teslim/BSM461_Proje_2A_G231210049_sunum.pdf
