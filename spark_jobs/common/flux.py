"""
Lecture de Kafka commune aux requêtes streaming (Bronze et Silver) et
lecture ponctuelle (batch) du référentiel machines depuis le topic CDC compacté.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import config


def lire_kafka(spark: SparkSession, topics: list[str], max_par_batch: int, tolerer_trous: bool) -> DataFrame:
    """Flux Kafka lu depuis le DÉBUT du journal (offset 0) quand le checkpoint est vide."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", ",".join(topics))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_par_batch)   # limite la taille d'un micro-batch (RAM)
        # Les topics CDC sont COMPACTÉS : des offsets disparaissent normalement.
        # Pour les capteurs (jamais compactés), un trou serait une vraie perte -> erreur.
        .option("failOnDataLoss", str(not tolerer_trous).lower())
        .load()
    )


def machines_connues(spark: SparkSession) -> list[str]:
    """Référentiel des machines = dernier état de chaque clé du topic CDC machines.

    Lecture batch du topic compacté (une centaine de messages) : on reste fidèle à
    Kappa, le référentiel vient lui aussi du journal Kafka.
    """
    df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", "maintenance.public.machines")
        .option("startingOffsets", "earliest").option("endingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(
            F.get_json_object(F.col("key").cast("string"), "$.machine_id").alias("machine_id"),
            F.get_json_object(F.col("value").cast("string"), "$.op").alias("op"),
            "offset",
        )
    )
    # Dernier message par machine ; une suppression ('d' ou tombstone) la retire du référentiel
    dernier = df.groupBy("machine_id").agg(F.max_by("op", "offset").alias("op"))
    return sorted(r["machine_id"] for r in
                  dernier.filter(F.col("op").isNotNull() & (F.col("op") != "d")).collect())
