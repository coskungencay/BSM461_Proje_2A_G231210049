#!/usr/bin/env bash
# Z11 K1 çaresinin denemesi: aynı 60 s'lik Kafka kesintisi, akış işi --kafka-sabir 30 ile
# (fetchOffset.numRetries 30 × 10 s). Varsayılanla iş ~70 s'de ölüyordu; bu ayarla ayakta kalıyor mu?
exec env KAPALI=60 SABIR=30 "$(dirname "$0")/kirilma_kafka.sh"
