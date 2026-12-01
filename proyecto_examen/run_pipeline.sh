#!/bin/bash
set -e

echo "=== [1/3] Ejecutando Productor Kafka (Open-Meteo Air Quality API) ==="
/home/ubuntu/venv/bin/python /home/ubuntu/Hadoop/proyecto_examen/producer/air_quality_producer.py \
  --bootstrap-servers 172.27.1.16:9092 \
  --topic air-quality-events

echo ""
echo "=== [2/3] Ejecutando Procesamiento Apache Spark (Cálculo de 3 Indicadores + JSON) ==="
docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /opt/proyecto_examen/spark/process_air_quality.py

echo ""
echo "=== [3/3] Verificando JSON generados en volumen Docker ==="
ls -lh /home/ubuntu/Hadoop/proyecto_examen/output/*/part-*.json

if [ -f "/home/ubuntu/Hadoop/proyecto_examen/automation/credentials.json" ] && [ -n "${SPREADSHEET_ID}" ]; then
  echo ""
  echo "=== [4/4] Transfiriendo resultados JSON a Google Sheets ==="
  /home/ubuntu/venv/bin/python /home/ubuntu/Hadoop/proyecto_examen/automation/json_to_sheets.py \
    --credentials /home/ubuntu/Hadoop/proyecto_examen/automation/credentials.json \
    --spreadsheet-id "${SPREADSHEET_ID}"
else
  echo ""
  echo "NOTA: Para transferir automáticamente a Google Sheets, configura credentials.json y SPREADSHEET_ID."
fi
