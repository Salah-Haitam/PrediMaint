"""
Configuration commune à tous les jobs Spark : topics, chemins du lakehouse,
version de la logique (rejeu Kappa) et création de la session Spark.
"""
from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

# --- Kafka ---------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_HISTORIQUE = "iot.sensors.history"
TOPIC_LIVE = "iot.sensors.raw"
TOPICS_CAPTEURS = [TOPIC_HISTORIQUE, TOPIC_LIVE]
TABLES_CDC = ["machines", "techniciens", "pieces", "interventions"]
TOPICS_CDC = [f"maintenance.public.{t}" for t in TABLES_CDC]

# --- Lakehouse (buckets MinIO) ---------------------------------------------------
BRONZE = "s3a://bronze"
SILVER = "s3a://silver"
GOLD = "s3a://gold"
QUARANTAINE = "s3a://quarantine"
CHECKPOINTS = "s3a://checkpoints"

# --- Versions de la logique ------------------------------------------------------
# Bronze ne contient AUCUNE logique métier (copie brute de Kafka) : version fixe,
# jamais rejouée. Silver et Gold suivent LOGIC_VERSION (fichier spark_jobs/LOGIC_VERSION,
# versionné dans Git) : "make replay" l'incrémente -> nouveaux checkpoints ->
# relecture de Kafka depuis l'offset 0.
BRONZE_VERSION = 1
FICHIER_VERSION = Path(__file__).resolve().parent.parent / "LOGIC_VERSION"


def logic_version() -> int:
    return int(FICHIER_VERSION.read_text().strip())


def table_bronze(topic: str) -> str:
    """Une table Bronze par source :
    iot.sensors.history -> bronze/capteurs_history ; maintenance.public.machines -> bronze/cdc_machines"""
    if topic == TOPIC_HISTORIQUE:
        return f"{BRONZE}/capteurs_history"
    if topic == TOPIC_LIVE:
        return f"{BRONZE}/capteurs_raw"
    return f"{BRONZE}/cdc_{topic.split('.')[-1]}"


def table_silver(nom: str) -> str:
    """silver/capteurs, silver/machines, silver/techniciens, silver/pieces, silver/interventions"""
    return f"{SILVER}/{nom}"


def table_quarantaine(nom: str) -> str:
    """Lignes rejetées par Great Expectations, avec leur raison : quarantine/capteurs..."""
    return f"{QUARANTAINE}/{nom}"


def checkpoint(job: str, version: int) -> str:
    """Checkpoint versionné : changer de version = repartir de l'offset 0."""
    return f"{CHECKPOINTS}/{job}/v{version}"


def session(nom: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName(nom)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
