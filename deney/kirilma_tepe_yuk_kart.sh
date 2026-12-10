#!/usr/bin/env bash
# Z11 K2'nin son adımı: kartın tepesi, 12.000 olay/s. Tek Python üreticisi ~5.200 olay/s'de doyduğu için
# 3 üretici paralel (her biri 4.000/s, ayrı tohumla). Ayrı etiket (k2t): ilk K2 koşusunun tablosu ve günlüğü korunur.
exec env PARALEL=3 ETIKET=k2t HIZLAR=12000 "$(dirname "$0")/kirilma_tepe_yuk.sh"
