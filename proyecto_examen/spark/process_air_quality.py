# -*- coding: utf-8 -*-
"""
Procesamiento Apache Spark (PySpark) para el Examen Final de Big Data (UDLA).
Consume eventos desde Apache Kafka ('air-quality-events'), limpia y deduplica
las mediciones, calcula 3 indicadores ambientales y persiste los resultados en
formato JSON dentro del volumen Docker (/opt/proyecto_examen/output).
"""

import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    from_json,
    lit,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    substring,
    sum as spark_sum,
    when,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "172.27.1.16:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "air-quality-events")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/opt/proyecto_examen/output")


def build_schema():
    """Define el esquema JSON esperado desde el tópico de Kafka."""
    return StructType([
        StructField("city", StringType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("timestamp", StringType(), True),
        StructField("pm2_5", DoubleType(), True),
        StructField("pm10", DoubleType(), True),
        StructField("european_aqi", IntegerType(), True),
        StructField("nitrogen_dioxide", DoubleType(), True),
        StructField("ozone", DoubleType(), True),
        StructField("carbon_monoxide", DoubleType(), True),
        StructField("ingested_at", StringType(), True),
    ])


def main():
    spark = (
        SparkSession.builder
        .appName("AirQualityKafkaIndicators")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("============================================================")
    print("Leyendo mensajes desde Kafka ({}) tópico '{}'...".format(KAFKA_BOOTSTRAP, KAFKA_TOPIC))
    print("============================================================")

    raw_kafka_df = (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    schema = build_schema()
    parsed_df = (
        raw_kafka_df
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
    )

    # Limpieza y deduplicación por ciudad y timestamp horario
    clean_df = (
        parsed_df
        .filter(
            col("city").isNotNull()
            & col("timestamp").isNotNull()
            & col("pm2_5").isNotNull()
            & col("pm10").isNotNull()
            & (col("pm10") > 0)
        )
        .dropDuplicates(["city", "timestamp"])
        .withColumn("hour_of_day", substring(col("timestamp"), 12, 2).cast(IntegerType()))
        .withColumn(
            "time_block",
            when((col("hour_of_day") >= 6) & (col("hour_of_day") < 12), "Manana (06-11)")
            .when((col("hour_of_day") >= 12) & (col("hour_of_day") < 19), "Tarde (12-18)")
            .otherwise("Noche (19-05)")
        )
        .cache()
    )

    total_records = clean_df.count()
    print("Total de registros válidos y deduplicados consumidos: {}".format(total_records))

    if total_records == 0:
        print("ADVERTENCIA: No se encontraron registros válidos en Kafka.")
        spark.stop()
        return

    processed_at = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

    # ------------------------------------------------------------------
    # INDICADOR 1: Perfil de Calidad del Aire por Ciudad
    # ------------------------------------------------------------------
    ind1_df = (
        clean_df
        .groupBy("city")
        .agg(
            count("*").alias("total_readings"),
            spark_round(avg("pm2_5"), 2).alias("avg_pm2_5"),
            spark_round(spark_max("pm2_5"), 2).alias("max_pm2_5"),
            spark_round(spark_min("pm2_5"), 2).alias("min_pm2_5"),
            spark_round(avg("pm10"), 2).alias("avg_pm10"),
            spark_round(spark_max("pm10"), 2).alias("max_pm10"),
            spark_round(avg("european_aqi"), 2).alias("avg_european_aqi"),
            spark_round(avg("nitrogen_dioxide"), 2).alias("avg_no2"),
        )
        .withColumn(
            "air_quality_status",
            when(col("avg_pm2_5") <= 15.0, "Bueno (Norma OMS)")
            .when(col("avg_pm2_5") <= 25.0, "Moderado")
            .otherwise("Danino / Alerta")
        )
        .withColumn("processed_at", lit(processed_at))
        .orderBy(col("avg_pm2_5").desc())
    )

    print("\n--- INDICADOR 1: Perfil de Calidad del Aire por Ciudad ---")
    ind1_df.show(truncate=False)

    # ------------------------------------------------------------------
    # INDICADOR 2: Tasa de Excedencia de Norma OMS (PM2.5 > 15 o PM10 > 45 ug/m3)
    # ------------------------------------------------------------------
    ind2_df = (
        clean_df
        .withColumn("exceeds_pm25_who", when(col("pm2_5") > 15.0, 1).otherwise(0))
        .withColumn("exceeds_pm10_who", when(col("pm10") > 45.0, 1).otherwise(0))
        .withColumn(
            "exceeds_any_who",
            when((col("pm2_5") > 15.0) | (col("pm10") > 45.0), 1).otherwise(0)
        )
        .groupBy("city")
        .agg(
            count("*").alias("total_hours"),
            spark_sum("exceeds_pm25_who").alias("hours_over_pm25_who"),
            spark_sum("exceeds_pm10_who").alias("hours_over_pm10_who"),
            spark_sum("exceeds_any_who").alias("hours_over_any_who"),
            spark_round((spark_sum("exceeds_any_who") / count("*")) * 100.0, 2).alias("who_exceedance_pct"),
        )
        .withColumn(
            "risk_level",
            when(col("who_exceedance_pct") >= 50.0, "Alto")
            .when(col("who_exceedance_pct") >= 20.0, "Medio")
            .otherwise("Bajo")
        )
        .withColumn("processed_at", lit(processed_at))
        .orderBy(col("who_exceedance_pct").desc())
    )

    print("\n--- INDICADOR 2: Tasa de Excedencia Norma OMS ---")
    ind2_df.show(truncate=False)

    # ------------------------------------------------------------------
    # INDICADOR 3: Ratio PM2.5 / PM10 por Ciudad y Bloque Horario
    # ------------------------------------------------------------------
    ind3_df = (
        clean_df
        .withColumn("pm_ratio", col("pm2_5") / col("pm10"))
        .groupBy("city", "time_block")
        .agg(
            count("*").alias("readings"),
            spark_round(avg("pm_ratio"), 3).alias("avg_pm25_pm10_ratio"),
            spark_round(avg("pm2_5"), 2).alias("avg_pm2_5"),
            spark_round(avg("pm10"), 2).alias("avg_pm10"),
        )
        .withColumn(
            "dominant_source_hint",
            when(col("avg_pm25_pm10_ratio") >= 0.60, "Combustion fina / Trafico")
            .otherwise("Mixto / Polvo grueso")
        )
        .withColumn("processed_at", lit(processed_at))
        .orderBy("city", "time_block")
    )

    print("\n--- INDICADOR 3: Ratio PM2.5 / PM10 por Ciudad y Bloque Horario ---")
    ind3_df.show(truncate=False)

    # ------------------------------------------------------------------
    # PERSISTENCIA EN JSON DENTRO DEL VOLUMEN DOCKER
    # ------------------------------------------------------------------
    path_ind1 = os.path.join(OUTPUT_DIR, "indicador_1_resumen_ciudades")
    path_ind2 = os.path.join(OUTPUT_DIR, "indicador_2_excedencia_oms")
    path_ind3 = os.path.join(OUTPUT_DIR, "indicador_3_ratio_horario")

    ind1_df.coalesce(1).write.mode("overwrite").json(path_ind1)
    ind2_df.coalesce(1).write.mode("overwrite").json(path_ind2)
    ind3_df.coalesce(1).write.mode("overwrite").json(path_ind3)

    print("============================================================")
    print("Resultados JSON guardados exitosamente en: {}".format(OUTPUT_DIR))
    print(" - {}".format(path_ind1))
    print(" - {}".format(path_ind2))
    print(" - {}".format(path_ind3))
    print("============================================================")

    spark.stop()


if __name__ == "__main__":
    main()
