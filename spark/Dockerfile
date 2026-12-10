# Kitin Spark imajı + servis deposu sürücüsü.
# Neden: akış işi sonuçlarını foreachBatch içinde MongoDB'ye anahtarlı (upsert) yazar — idempotent yazma (Z6, Z8).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir pymongo==4.10.1
