#!/usr/bin/env python3
"""
Productor Apache Kafka para el Examen Final de Big Data (UDLA).
Consulta la API Open-Meteo Air Quality para 5 ciudades de Chile y publica
cada medición horaria como evento JSON en el tópico 'air-quality-events'.
"""

import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("air-quality-producer")

API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

CITIES = [
    {"city": "Santiago", "latitude": -33.4489, "longitude": -70.6693},
    {"city": "Valparaiso", "latitude": -33.0472, "longitude": -71.6127},
    {"city": "Concepcion", "latitude": -36.8201, "longitude": -73.0444},
    {"city": "Temuco", "latitude": -38.7359, "longitude": -72.5904},
    {"city": "Antofagasta", "latitude": -23.6509, "longitude": -70.3975},
]

HOURLY_VARS = "pm10,pm2_5,carbon_monoxide,nitrogen_dioxide,ozone,european_aqi"


def fetch_city_air_quality(city_info: dict, past_days: int = 2, forecast_days: int = 1) -> list:
    """Consulta la API Open-Meteo Air Quality y transforma las series horarias en eventos."""
    params = {
        "latitude": city_info["latitude"],
        "longitude": city_info["longitude"],
        "hourly": HOURLY_VARS,
        "past_days": past_days,
        "forecast_days": forecast_days,
        "timezone": "America/Santiago",
    }
    response = requests.get(API_URL, params=params, timeout=20)
    response.raise_for_status()
    payload = response.json()

    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    pm10_list = hourly.get("pm10", [])
    pm25_list = hourly.get("pm2_5", [])
    co_list = hourly.get("carbon_monoxide", [])
    no2_list = hourly.get("nitrogen_dioxide", [])
    o3_list = hourly.get("ozone", [])
    aqi_list = hourly.get("european_aqi", [])

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    events = []

    for idx, ts in enumerate(times):
        event = {
            "city": city_info["city"],
            "latitude": city_info["latitude"],
            "longitude": city_info["longitude"],
            "timestamp": ts,
            "pm2_5": pm25_list[idx] if idx < len(pm25_list) else None,
            "pm10": pm10_list[idx] if idx < len(pm10_list) else None,
            "european_aqi": aqi_list[idx] if idx < len(aqi_list) else None,
            "nitrogen_dioxide": no2_list[idx] if idx < len(no2_list) else None,
            "ozone": o3_list[idx] if idx < len(o3_list) else None,
            "carbon_monoxide": co_list[idx] if idx < len(co_list) else None,
            "ingested_at": ingested_at,
        }
        events.append(event)

    return events


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    """Crea y retorna una instancia de KafkaProducer con serialización JSON."""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )


def publish_batch(producer: KafkaProducer, topic: str, past_days: int, forecast_days: int) -> int:
    """Obtiene datos de todas las ciudades y los publica en el tópico Kafka."""
    total_sent = 0
    for city_info in CITIES:
        try:
            events = fetch_city_air_quality(
                city_info, past_days=past_days, forecast_days=forecast_days
            )
            city_sent = 0
            for event in events:
                future = producer.send(topic, key=city_info["city"], value=event)
                future.get(timeout=10)
                city_sent += 1
            total_sent += city_sent
            logger.info(
                "Ciudad %-12s -> %d mensajes publicados en tópico '%s'",
                city_info["city"],
                city_sent,
                topic,
            )
        except requests.RequestException as exc:
            logger.error("Error consultando API para %s: %s", city_info["city"], exc)
        except KafkaError as exc:
            logger.error("Error enviando a Kafka para %s: %s", city_info["city"], exc)

    producer.flush()
    return total_sent


def main():
    parser = argparse.ArgumentParser(
        description="Productor Kafka para Open-Meteo Air Quality API"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="172.27.1.16:9092",
        help="Servidores Kafka (default: 172.27.1.16:9092)",
    )
    parser.add_argument(
        "--topic",
        default="air-quality-events",
        help="Tópico destino en Kafka (default: air-quality-events)",
    )
    parser.add_argument(
        "--past-days",
        type=int,
        default=2,
        help="Días históricos a consultar (default: 2)",
    )
    parser.add_argument(
        "--forecast-days",
        type=int,
        default=1,
        help="Días de pronóstico a consultar (default: 1)",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=0,
        help="Si > 0, repite la consulta cada N segundos (modo continuo)",
    )
    args = parser.parse_args()

    logger.info(
        "Conectando a Kafka en %s (tópico: %s)...",
        args.bootstrap_servers,
        args.topic,
    )
    producer = create_producer(args.bootstrap_servers)

    try:
        while True:
            sent = publish_batch(
                producer, args.topic, args.past_days, args.forecast_days
            )
            logger.info("Lote completado. Total mensajes enviados: %d", sent)
            if args.interval <= 0:
                break
            logger.info("Esperando %d segundos para siguiente consulta...", args.interval)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        logger.info("Productor detenido por el usuario.")
    finally:
        producer.close()
        logger.info("Conexión Kafka cerrada.")


if __name__ == "__main__":
    sys.exit(main())
