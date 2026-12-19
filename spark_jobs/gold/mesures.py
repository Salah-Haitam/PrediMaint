"""
GOLD : agrégats HORAIRES des capteurs par machine -> gold/mesures_horaires.

Une ligne = une machine pendant une heure : nombre de relevés, moyenne, écart-type,
min et max de chaque capteur. C'est la base des features ML (Phase 4) et des courbes
du dashboard.

Deux requêtes, MÊME fonction d'agrégation (une seule logique) :

  gold_mesures_live (flux temps réel iot.sensors.raw)
    -> fenêtre d'1 heure avec WATERMARK de 10 minutes : une heure est écrite une fois
       close (append), et un relevé qui arrive plus de 10 min après la fin de son heure
       est ignoré. C'est le SEUL watermark du pipeline (décision CONTEXTE_PROJET.md §3).

  gold_mesures_historique (historique iot.sensors.history)
    -> PAS de watermark : l'historique est rejoué machine par machine, donc dans le
       désordre à l'échelle du parc (la machine M-090 en 2025 arrive après la machine
       M-001 en 2026). Un watermark jetterait presque tout. On additionne donc, à chaque
       micro-batch, des sommes partielles (n, somme, somme des carrés, min, max)
       dans la table par MERGE : le résultat est exact quel que soit l'ordre d'arrivée.

Les deux requêtes lisent Silver (append-only) en flux Delta, filtré sur la version
de logique courante.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from common import config

CAPTEURS = ["temperature_c", "vibration_mm_s", "pression_bar", "vitesse_tr_min"]
TABLE = "mesures_horaires"
WATERMARK = "10 minutes"
CLES = ["machine_id", "heure", "logic_version"]

# Identifiant d'idempotence Delta, lié au checkpoint (cf. config.id_idempotence) ; fixé par demarrer()
_ID_TXN = ""


def _sommes(capteur: str) -> list[Column]:
    """Statistiques additives d'un capteur (on peut les additionner entre micro-batches)."""
    c = F.col(capteur)
    return [
        F.count(c).alias(f"{capteur}_n"),
        F.sum(c).alias(f"{capteur}_somme"),
        F.sum(c * c).alias(f"{capteur}_somme_carres"),
        F.min(c).alias(f"{capteur}_min"),
        F.max(c).alias(f"{capteur}_max"),
    ]


def _derivees(df: DataFrame) -> DataFrame:
    """Moyenne et écart-type (échantillon) calculés à partir des sommes."""
    for c in CAPTEURS:
        n, s, s2 = F.col(f"{c}_n"), F.col(f"{c}_somme"), F.col(f"{c}_somme_carres")
        variance = (s2 - s * s / n) / (n - 1)
        df = (df.withColumn(f"{c}_moyenne", F.round(s / n, 4))
                .withColumn(f"{c}_ecart_type",
                            F.when(n > 1, F.round(F.sqrt(F.greatest(variance, F.lit(0.0))), 4))))
    return df


def agreger(df: DataFrame) -> DataFrame:
    """Agrégat horaire par machine (utilisé par les deux requêtes)."""
    return (
        df.groupBy("machine_id", F.window("event_ts", "1 hour").alias("w"))
        .agg(F.count("*").alias("nb_releves"), *[x for c in CAPTEURS for x in _sommes(c)])
        .withColumn("heure", F.col("w.start")).drop("w")
    )


def _silver(spark: SparkSession, source: str) -> DataFrame:
    return (spark.readStream.format("delta")
            .option("maxFilesPerTrigger", 200)            # lots de taille raisonnable au rattrapage
            .load(config.table_silver("capteurs"))
            .filter((F.col("source") == source) & (F.col("logic_version") == config.logic_version())))


def _creer_table_si_absente(spark: SparkSession, exemple: DataFrame) -> str:
    chemin = config.table_gold(TABLE)
    if not DeltaTable.isDeltaTable(spark, chemin):
        exemple.limit(0).write.format("delta").partitionBy("source").save(chemin)
    return chemin


def _finaliser(df: DataFrame, source: str) -> DataFrame:
    return _derivees(df).withColumn("source", F.lit(source)) \
        .withColumn("logic_version", F.lit(config.logic_version())) \
        .withColumn("maj_ts", F.current_timestamp())


# --- Requête historique : MERGE des sommes partielles (pas de watermark) -------------
def _merge_historique(batch: DataFrame, batch_id: int) -> None:
    spark = batch.sparkSession
    partiel = _finaliser(agreger(batch), config.TOPIC_HISTORIQUE)
    chemin = _creer_table_si_absente(spark, partiel)
    # Nouvelles sommes = anciennes + partielles ; moyenne et écart-type recalculés à partir d'elles
    maj = {"nb_releves": "t.nb_releves + s.nb_releves", "maj_ts": "s.maj_ts"}
    for c in CAPTEURS:
        n = f"(t.{c}_n + s.{c}_n)"
        somme = f"(coalesce(t.{c}_somme, 0) + coalesce(s.{c}_somme, 0))"
        carres = f"(coalesce(t.{c}_somme_carres, 0) + coalesce(s.{c}_somme_carres, 0))"
        maj[f"{c}_n"] = n
        maj[f"{c}_somme"] = somme
        maj[f"{c}_somme_carres"] = carres
        maj[f"{c}_min"] = f"least(t.{c}_min, s.{c}_min)"
        maj[f"{c}_max"] = f"greatest(t.{c}_max, s.{c}_max)"
        maj[f"{c}_moyenne"] = f"round({somme} / {n}, 4)"
        maj[f"{c}_ecart_type"] = (f"CASE WHEN {n} > 1 THEN round(sqrt(greatest(({carres} - {somme} * {somme} / {n})"
                                  f" / ({n} - 1), 0)), 4) END")
    cond = " AND ".join(f"t.{k} = s.{k}" for k in CLES) + f" AND t.source = '{config.TOPIC_HISTORIQUE}'"
    # Additionner n'est PAS idempotent : si ce lot est rejoué après un crash (MERGE déjà
    # validé mais checkpoint pas encore écrit), les sommes compteraient deux fois.
    # Delta ignore un MERGE dont (txnAppId, txnVersion) est déjà enregistré. La session
    # d'une requête streaming lui est propre (clone) : ce réglage ne touche pas les autres.
    spark.conf.set("spark.databricks.delta.write.txnAppId", _ID_TXN)
    spark.conf.set("spark.databricks.delta.write.txnVersion", str(batch_id))
    try:
        (DeltaTable.forPath(spark, chemin).alias("t")
         .merge(partiel.alias("s"), cond)
         .whenMatchedUpdate(set=maj)
         .whenNotMatchedInsertAll()
         .execute())
    finally:
        spark.conf.unset("spark.databricks.delta.write.txnAppId")
        spark.conf.unset("spark.databricks.delta.write.txnVersion")


def demarrer(spark: SparkSession) -> list:
    global _ID_TXN
    v = config.logic_version()
    _ID_TXN = config.id_idempotence(spark, "gold_mesures_historique", v)
    hist = (
        _silver(spark, config.TOPIC_HISTORIQUE)
        .writeStream.queryName("gold_mesures_historique")
        .foreachBatch(_merge_historique)
        .option("checkpointLocation", config.checkpoint("gold_mesures_historique", v))
        .trigger(processingTime="30 seconds")
        .start()
    )
    live = (
        _silver(spark, config.TOPIC_LIVE)
        .withWatermark("event_ts", WATERMARK)               # <- le watermark du pipeline
        .transform(agreger)
        .transform(lambda df: _finaliser(df, config.TOPIC_LIVE))
        .writeStream.queryName("gold_mesures_live")
        .format("delta").outputMode("append").partitionBy("source")
        .option("checkpointLocation", config.checkpoint("gold_mesures_live", v))
        .trigger(processingTime="30 seconds")
        .start(config.table_gold(TABLE))
    )
    return [hist, live]
