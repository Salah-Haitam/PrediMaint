"""
Couche BRONZE : copie brute et SANS PERTE des topics Kafka en tables Delta.

Une table par source (cf. common/config.table_bronze) :
  bronze/capteurs_history, bronze/capteurs_raw,
  bronze/cdc_machines, bronze/cdc_techniciens, bronze/cdc_pieces, bronze/cdc_interventions

Colonnes : valeur brute (chaîne JSON, ou NULL pour un tombstone CDC) + traçabilité
Kafka (topic, partition, offset, kafka_timestamp) + ingestion_ts + source.
Aucun parsing ici : le typage et les contrôles qualité sont faits en Silver.

Deux requêtes streaming (capteurs et CDC), chacune écrivant dans plusieurs
tables via foreachBatch. L'écriture Delta utilise txnAppId/txnVersion :
si un micro-batch est rejoué après une panne, Delta l'ignore (exactly-once).
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import config


def _lire_kafka(spark: SparkSession, topics: list[str], max_par_batch: int, tolerer_trous: bool) -> DataFrame:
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


def _colonnes_bronze(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("valeur_brute"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingestion_ts"),
        F.col("topic").alias("source"),
        F.lit(config.BRONZE_VERSION).alias("logic_version"),
    )


def _ecrire_par_topic(nom_requete: str):
    """Fabrique la fonction foreachBatch : répartit le micro-batch par topic."""
    def ecrire(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        # Un seul job Spark pour savoir quels topics sont présents dans ce batch
        presents = [r["topic"] for r in batch.groupBy("topic").count().collect()]
        for topic in presents:
            (
                batch.filter(F.col("topic") == topic)
                .write.format("delta").mode("append")
                # Idempotence : (txnAppId, txnVersion) déjà écrit -> Delta ignore l'écriture
                .option("txnAppId", f"{nom_requete}:{topic}")
                .option("txnVersion", batch_id)
                .save(config.table_bronze(topic))
            )
        batch.unpersist()
    return ecrire


def demarrer(spark: SparkSession) -> list:
    """Démarre les requêtes Bronze et les renvoie (l'application attend leur fin)."""
    requetes = []
    for nom, topics, max_batch, trous in [
        ("bronze_capteurs", config.TOPICS_CAPTEURS, 300_000, False),
        ("bronze_cdc", config.TOPICS_CDC, 50_000, True),
    ]:
        q = (
            _colonnes_bronze(_lire_kafka(spark, topics, max_batch, trous))
            .writeStream.queryName(nom)
            .foreachBatch(_ecrire_par_topic(nom))
            .option("checkpointLocation", config.checkpoint(nom, config.BRONZE_VERSION))
            .trigger(processingTime="15 seconds")
            .start()
        )
        requetes.append(q)
    return requetes
