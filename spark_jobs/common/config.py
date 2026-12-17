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


def table_gold(nom: str) -> str:
    """gold/mesures_horaires, gold/fait_interventions, gold/dim_machine, gold/cube_pannes..."""
    return f"{GOLD}/{nom}"


def table_quarantaine(nom: str) -> str:
    """Lignes rejetées par Great Expectations, avec leur raison : quarantine/capteurs..."""
    return f"{QUARANTAINE}/{nom}"


def checkpoint(job: str, version: int) -> str:
    """Checkpoint versionné : changer de version = repartir de l'offset 0."""
    return f"{CHECKPOINTS}/{job}/v{version}"


def id_idempotence(spark: SparkSession, job: str, version: int) -> str:
    """Identifiant d'idempotence Delta (txnAppId) LIÉ AU CHECKPOINT de la requête.

    Delta ignore une écriture dont (txnAppId, txnVersion=batchId) est déjà enregistré.
    Or un checkpoint neuf (nouvelle version, ou checkpoint supprimé) fait repartir les
    batchId de 0 : avec un identifiant fixe, toutes ces écritures seraient ignorées en
    silence. On stocke donc un identifiant aléatoire DANS le dossier du checkpoint :
    nouveau checkpoint => nouvel identifiant ; redémarrage => même identifiant.
    """
    import uuid
    jvm = spark.sparkContext._jvm
    chemin = jvm.org.apache.hadoop.fs.Path(f"{checkpoint(job, version)}/_txn_app_id")
    fs = chemin.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(chemin):
        flux = fs.open(chemin)
        try:
            return jvm.org.apache.commons.io.IOUtils.toString(flux, "UTF-8").strip()
        finally:
            flux.close()
    ident = f"{job}:v{version}:{uuid.uuid4().hex[:12]}"
    sortie = fs.create(chemin, False)
    try:
        sortie.write(bytearray(ident.encode()))
    finally:
        sortie.close()
    return ident


def session(nom: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName(nom)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
