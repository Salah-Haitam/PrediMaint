"""
Couche SILVER des capteurs : Kafka (iot.sensors.history + iot.sensors.raw) -> silver/capteurs.

Lecture DIRECTE de Kafka depuis l'offset 0 (et non de Bronze) : quand on incrémente
LOGIC_VERSION, le checkpoint change, et Silver est reconstruit à partir du journal
(rejeu Kappa).

Pour chaque micro-batch (foreachBatch) :
  1. typage : JSON -> colonnes typées (timestamp, double) ;
  2. JSON illisible ou sans event_id                  -> quarantaine "json_invalide" ;
  3. déduplication :
       - même message Kafka (topic, partition, offset) : supprimé (rejeu technique) ;
       - même event_id (clé métier) dans le lot ou déjà en Silver -> quarantaine "doublon" ;
  4. Great Expectations (quality/suites.py) : valeurs manquantes, hors plage,
     machine inconnue                                   -> quarantaine avec la raison ;
  5. lignes valides -> silver/capteurs (Delta, partitionné par mois).

Pas de watermark ici (décision CONTEXTE_PROJET.md §3) : aucune donnée n'est jetée pour retard.
Écritures idempotentes (txnAppId/txnVersion) : un micro-batch rejoué n'est pas écrit deux fois.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import config, flux
from quality import suites
from silver import validation

NOM = "silver_capteurs"
CLE = "event_id"
SCHEMA_JSON = ("schema_version int, event_id string, machine_id string, event_ts string, "
               "temperature_c double, vibration_mm_s double, pression_bar double, vitesse_tr_min double")
# Identifiant d'idempotence Delta, lié au checkpoint (cf. config.id_idempotence) ; fixé par demarrer()
_ID_TXN = ""
COLONNES_SILVER = ["event_id", "machine_id", "event_ts", "temperature_c", "vibration_mm_s",
                   "pression_bar", "vitesse_tr_min", "nb_capteurs_manquants", "mois", "source", "kafka_partition",
                   "kafka_offset", "ingestion_ts", "logic_version"]


def _typer(batch: DataFrame) -> DataFrame:
    j = F.from_json(F.col("valeur_brute"), SCHEMA_JSON)
    return (
        batch.select(
            F.col("value").cast("string").alias("valeur_brute"),
            F.col("topic").alias("source"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .withColumn("j", j)
        .select(
            "*",
            F.col("j.event_id").alias("event_id"),
            F.col("j.machine_id").alias("machine_id"),
            F.to_timestamp("j.event_ts").alias("event_ts"),
            *[F.col(f"j.{c}").alias(c) for c in suites.PLAGES_CAPTEURS],
        )
        .drop("j")
        .withColumn("nb_capteurs_manquants",
                    sum(F.col(c).isNull().cast("int") for c in suites.PLAGES_CAPTEURS))
        .withColumn("mois", F.date_format("event_ts", "yyyy-MM"))
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("logic_version", F.lit(config.logic_version()))
    )


def _doublons_deja_en_silver(spark: SparkSession, lot: DataFrame, mois: list[str]) -> DataFrame:
    """Lignes du lot dont l'event_id est DÉJÀ en Silver (même version de logique),
    venant d'un AUTRE message Kafka. Comparer les coordonnées Kafka évite de prendre
    pour un doublon une ligne écrite par ce même lot avant un redémarrage."""
    chemin = config.table_silver("capteurs")
    if not mois or not DeltaTable.isDeltaTable(spark, chemin):
        return lot.limit(0)
    existants = (
        spark.read.format("delta").load(chemin)
        .filter(F.col("mois").isin(mois) & (F.col("logic_version") == config.logic_version()))
        .select(CLE, F.col("source").alias("s2"), F.col("kafka_partition").alias("p2"),
                F.col("kafka_offset").alias("o2"))
    )
    cond = ((lot[CLE] == existants[CLE])
            & ~((lot["source"] == existants["s2"]) & (lot["kafka_partition"] == existants["p2"])
                & (lot["kafka_offset"] == existants["o2"])))
    return lot.join(existants, cond, "left_semi")


def _ecrire(df: DataFrame, chemin: str, batch_id: int, partition: str | None = None) -> None:
    w = (df.write.format("delta").mode("append")
         .option("txnAppId", f"{_ID_TXN}:{chemin}").option("txnVersion", batch_id)
         .option("mergeSchema", "true"))     # évolution de schéma (nouvelle colonne entre versions)
    if partition:
        w = w.partitionBy(partition)
    w.save(chemin)


def traiter_lot(batch: DataFrame, batch_id: int) -> None:
    spark = batch.sparkSession
    lot = _typer(batch).dropDuplicates(["source", "kafka_partition", "kafka_offset"]).persist()

    # --- 2. JSON illisible ----------------------------------------------------------
    illisibles = lot.filter(F.col(CLE).isNull()).withColumn("raison_rejet", F.lit("json_invalide"))
    lisibles = lot.filter(F.col(CLE).isNotNull())

    # --- 3. Doublons sur la clé métier event_id -------------------------------------
    rang = F.row_number().over(Window.partitionBy(CLE).orderBy("source", "kafka_partition", "kafka_offset"))
    lisibles = lisibles.withColumn("_rang", rang)
    doublons_lot = lisibles.filter("_rang > 1").drop("_rang")
    uniques = lisibles.filter("_rang = 1").drop("_rang")
    mois = [r["mois"] for r in uniques.select("mois").distinct().collect() if r["mois"]]
    doublons_silver = _doublons_deja_en_silver(spark, uniques, mois)
    doublons = doublons_lot.unionByName(doublons_silver).withColumn("raison_rejet", F.lit("doublon"))
    candidats = uniques.join(doublons_silver.select(CLE), CLE, "left_anti").persist()

    # --- 4. Great Expectations -------------------------------------------------------
    regles = suites.suite_capteurs(flux.machines_connues(spark), config.logic_version())
    valides, rejetes_ge, compteur = validation.valider(candidats, regles, CLE, "capteurs")

    # --- 5. Écritures ---------------------------------------------------------------
    quarantaine = (illisibles.unionByName(doublons).unionByName(rejetes_ge)
                   .withColumn("rejet_ts", F.current_timestamp()))
    _ecrire(quarantaine, config.table_quarantaine("capteurs"), batch_id)
    _ecrire(valides.select(*COLONNES_SILVER), config.table_silver("capteurs"), batch_id, "mois")

    nb_lot = lot.count()
    if nb_lot:
        rejets = dict(compteur)
        print(f"[SILVER capteurs] lot {batch_id} : {nb_lot} messages, rejets GE {rejets}")
    candidats.unpersist()
    lot.unpersist()


def demarrer(spark: SparkSession):
    global _ID_TXN
    version = config.logic_version()
    _ID_TXN = config.id_idempotence(spark, NOM, version)
    return (
        flux.lire_kafka(spark, config.TOPICS_CAPTEURS, 300_000, tolerer_trous=False)
        .writeStream.queryName(NOM)
        .foreachBatch(traiter_lot)
        .option("checkpointLocation", config.checkpoint(NOM, version))
        .trigger(processingTime="20 seconds")
        .start()
    )
