"""
Couche SILVER des tables métier : topics CDC Debezium -> silver/{machines, techniciens, pieces, interventions}.

Chaque message Debezium décrit un changement d'une ligne Postgres :
  op = r (lecture du snapshot initial), c (INSERT), u (UPDATE), d (DELETE) ;
  après un DELETE vient un « tombstone » (valeur nulle), qui sert aussi au droit à l'oubli.

Pour chaque micro-batch (foreachBatch) et chaque table :
  1. typage de l'état « after » (dates, timestamps) ;
  2. on garde le DERNIER changement de chaque clé dans le lot (ordre des offsets) ;
  3. techniciens : pseudonymisation (silver/pseudonymisation.py) ;
     interventions : contrôle Great Expectations, rejets -> quarantine/interventions ;
  4. MERGE Delta sur la clé primaire : suppression si 'd' ou tombstone, sinon mise à jour
     ou insertion. Le MERGE est idempotent : rejouer le lot donne le même résultat.

Silver contient donc le DERNIER ÉTAT de chaque table, comme le topic compacté.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI
(pseudonymisation : Haitam SALAH-EDDINE).
"""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import config, flux
from quality import suites
from gold import cube
from silver import pseudonymisation, validation

NOM = "silver_cdc"

# Identifiant d'idempotence Delta, lié au checkpoint (cf. config.id_idempotence) ; fixé par demarrer()
_ID_TXN = ""

# Pour chaque table : clé primaire et schéma JSON de l'état "after" (types Debezium).
# Les timestamps arrivent en texte ISO 8601 ; un DATE arrive en nombre de jours depuis le 01/01/1970.
TABLES = {
    "machines": {
        "cle": "machine_id",
        "schema": "machine_id string, type_machine string, site string, ligne string, "
                  "date_mise_en_service int, updated_at string",
    },
    "techniciens": {
        "cle": "technicien_id",
        "schema": "technicien_id int, matricule string, nom string, prenom string, email string, "
                  "site string, updated_at string",
    },
    "pieces": {
        "cle": "piece_id",
        "schema": "piece_id string, libelle string, type_panne string, cout_unitaire double, updated_at string",
    },
    "interventions": {
        "cle": "intervention_id",
        "schema": "intervention_id long, code_intervention string, machine_id string, technicien_id int, "
                  "type_intervention string, type_panne string, date_debut string, date_fin string, "
                  "statut string, piece_id string, quantite_pieces int, cout_main_oeuvre double, "
                  "cout_pieces double, updated_at string",
    },
}
TIMESTAMPS = {"updated_at", "date_debut", "date_fin"}
DATES_EN_JOURS = {"date_mise_en_service"}


def _typer(after, schema: str) -> list:
    """Colonnes Silver typées à partir de la structure "after"."""
    colonnes = []
    for nom in (champ.split()[0] for champ in schema.split(",")):
        c = after[nom]
        if nom in TIMESTAMPS:
            c = F.to_timestamp(c)
        elif nom in DATES_EN_JOURS:
            c = F.date_add(F.lit("1970-01-01").cast("date"), c)
        colonnes.append(c.alias(nom))
    return colonnes


def _dernier_etat(lot: DataFrame, table: str) -> DataFrame:
    """Typage + dernier changement par clé. Colonne _suppression = DELETE ou tombstone."""
    t = TABLES[table]
    cle = t["cle"]
    type_cle = t["schema"].split(",")[0].split()[1]
    df = lot.select(
        F.get_json_object(F.col("key").cast("string"), f"$.{cle}").cast(type_cle).alias("_cle"),
        F.from_json(F.col("value").cast("string"), f"op string, after struct<{t['schema']}>").alias("e"),
        F.col("value").isNull().alias("_tombstone"),
        "offset",
    )
    dernier = Window.partitionBy("_cle").orderBy(F.col("offset").desc())
    df = df.withColumn("_rang", F.row_number().over(dernier)).filter("_rang = 1")
    return df.select(
        F.col("_cle"),
        (F.col("_tombstone") | (F.col("e.op") == "d")).alias("_suppression"),
        *_typer(F.col("e.after"), t["schema"]),
    )


def _merge(spark: SparkSession, source: DataFrame, table: str) -> None:
    cle = TABLES[table]["cle"]
    chemin = config.table_silver(table)
    colonnes = [c for c in source.columns if not c.startswith("_")]
    if not DeltaTable.isDeltaTable(spark, chemin):
        source.select(*colonnes).limit(0).write.format("delta").save(chemin)
    (
        DeltaTable.forPath(spark, chemin).alias("t")
        .merge(source.alias("s"), f"t.{cle} = s._cle")
        .whenMatchedDelete(condition="s._suppression")
        .whenMatchedUpdate(condition="NOT s._suppression", set={c: f"s.{c}" for c in colonnes})
        .whenNotMatchedInsert(condition="NOT s._suppression", values={c: f"s.{c}" for c in colonnes})
        .execute()
    )


def traiter_lot(batch: DataFrame, batch_id: int) -> None:
    spark = batch.sparkSession
    batch.persist()
    presents = [r["topic"] for r in batch.select("topic").distinct().collect()]
    for topic in presents:
        table = topic.split(".")[-1]
        etat = _dernier_etat(batch.filter(F.col("topic") == topic), table)
        etat = etat.withColumn("logic_version", F.lit(config.logic_version()))

        if table == "techniciens":
            etat = pseudonymisation.pseudonymiser_techniciens(etat)

        if table == "interventions":
            # Colonnes dérivées contrôlées par GE (et utiles à Gold)
            etat = (etat
                    .withColumn("cout_total", F.col("cout_main_oeuvre") + F.col("cout_pieces"))
                    .withColumn("duree_min", (F.col("date_fin").cast("long")
                                              - F.col("date_debut").cast("long")) / 60.0)).persist()
            a_valider = etat.filter("NOT _suppression")
            valides, rejetes, compteur = validation.valider(a_valider, suites.suite_interventions(),
                                                            "intervention_id", "interventions")
            if compteur:
                print(f"[SILVER cdc] lot {batch_id} interventions : rejets GE {dict(compteur)}")
                (rejetes.drop("_cle", "_suppression").withColumn("rejet_ts", F.current_timestamp())
                 .write.format("delta").mode("append")
                 .option("txnAppId", f"{_ID_TXN}:quarantaine").option("txnVersion", batch_id)
                 .save(config.table_quarantaine("interventions")))
            etat = valides.unionByName(etat.filter("_suppression"))

        _merge(spark, etat, table)
    batch.unpersist()

    # Gold (cube, KPI) : petites tables recalculées dès que la base maintenance change
    if presents:
        volumes = cube.construire(spark)
        print(f"[GOLD cube] lot {batch_id} : {volumes}")


def demarrer(spark: SparkSession):
    global _ID_TXN
    _ID_TXN = config.id_idempotence(spark, NOM, config.logic_version())
    return (
        flux.lire_kafka(spark, config.TOPICS_CDC, 50_000, tolerer_trous=True)
        .writeStream.queryName(NOM)
        .foreachBatch(traiter_lot)
        .option("checkpointLocation", config.checkpoint(NOM, config.logic_version()))
        .trigger(processingTime="20 seconds")
        .start()
    )
