"""
SCORING : applique le modèle « champion » du Model Registry aux heures récentes et écrit
la table Gold des prédictions, lue par Superset (compte bi_ro, bucket gold).

  gold/predictions : machine_id, heure, site, ligne, type_machine,
                     probabilite_panne_24h, alerte (oui/non selon le seuil du modèle),
                     seuil, modele_version, modele_algorithme, logic_version, score_ts

- Le modèle et son seuil viennent du registre MLflow : models:/predimaint_panne_24h@champion
  (le seuil choisi sur la validation est stocké en tag de la version).
- Heures scorées : les DERNIERS JOURS (par défaut 7) de chaque machine, flux live compris.
  Les heures en panne/réparation ne sont pas scorées (la panne est déjà là).
- MERGE sur (machine_id, heure, modele_version) : relancer le scoring met à jour les mêmes
  lignes, sans doublon.

Lancement : make ml-score
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
from __future__ import annotations

import argparse
import os

import mlflow
from delta.tables import DeltaTable
from mlflow.tracking import MlflowClient
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import config
from ml import features
from ml.entrainement import NOM_MODELE, preparer_mlflow_spark

TABLE = "predictions"


def charger_champion(spark, numero: str) -> PipelineModel:
    """Charge le modèle Spark d'une version du Model Registry (celle du champion, ou celle
    figée pour la soutenance par make freeze-demo).

    mlflow.spark.load_model() échoue ici sur un défaut de Hadoop 3.3.4 (copie d'un dossier
    local vers S3A : « Cannot get relative path »). On fait la même chose en 3 étapes :
    1. téléchargement de l'artefact du registre (models:/<nom>/<numéro>) en local ;
    2. copie fichier par fichier vers s3a://mlflow/tmp/ (lisible par les executors) ;
    3. PipelineModel.load() depuis S3A.
    """
    local = os.path.join(mlflow.artifacts.download_artifacts(f"models:/{NOM_MODELE}/{numero}"), "sparkml")
    dest = f"s3a://mlflow/tmp/scoring-v{numero}"
    jvm = spark.sparkContext._jvm
    fs = jvm.org.apache.hadoop.fs.Path(dest).getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    for dossier, _, fichiers in os.walk(local):
        for nom in fichiers:
            chemin = os.path.join(dossier, nom)
            relatif = os.path.relpath(chemin, local).replace(os.sep, "/")
            sortie = fs.create(jvm.org.apache.hadoop.fs.Path(f"{dest}/{relatif}"), True)
            try:
                with open(chemin, "rb") as f:
                    sortie.write(bytearray(f.read()))
            finally:
                sortie.close()
    return PipelineModel.load(dest)


def predire(spark, modele: PipelineModel, lignes, version, seuil: float):
    """Probabilité de panne < 24 h et alerte (≥ seuil du champion) pour des lignes de features."""
    preds = (modele.transform(lignes)
             .withColumn("probabilite_panne_24h", F.round(vector_to_array("probability")[1], 4))
             .select("machine_id", "heure", "site", "type_machine", "probabilite_panne_24h")
             .withColumn("alerte", F.when(F.col("probabilite_panne_24h") >= seuil, "oui").otherwise("non"))
             .withColumn("seuil", F.lit(round(seuil, 4)))
             .withColumn("modele_version", F.lit(int(version.version)))
             .withColumn("modele_algorithme", F.lit(version.tags.get("algorithme", "")))
             .withColumn("logic_version", F.lit(config.logic_version()))
             .withColumn("score_ts", F.current_timestamp()))
    lignes_machines = spark.read.format("delta").load(config.table_gold("dim_machine")).select("machine_id", "ligne")
    return preds.join(lignes_machines, "machine_id", "left")


def ecrire(spark, preds) -> str:
    """MERGE dans gold/predictions sur (machine, heure, version du modèle) : pas de doublon."""
    chemin = config.table_gold(TABLE)
    if not DeltaTable.isDeltaTable(spark, chemin):
        preds.limit(0).write.format("delta").save(chemin)
    (DeltaTable.forPath(spark, chemin).alias("t")
     .merge(preds.alias("s"), "t.machine_id = s.machine_id AND t.heure = s.heure "
                              "AND t.modele_version = s.modele_version")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    return chemin


def champion(client: MlflowClient, alias: str = "champion"):
    """Version du Model Registry désignée par un alias (« champion » par défaut) et son seuil
    de décision (tag « seuil »)."""
    version = client.get_model_version_by_alias(NOM_MODELE, alias)
    return version, float(version.tags["seuil"])


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--jours", type=int, default=7, help="nombre de jours récents à scorer par machine")
    a = p.parse_args()

    spark = config.session("ml-scoring")
    preparer_mlflow_spark(spark)
    client = MlflowClient()
    version, seuil = champion(client)
    modele = charger_champion(spark, version.version)

    feats = features.colonnes_features()
    df = spark.read.format("delta").load(config.table_gold(features.TABLE)).fillna(0.0, subset=feats)
    # Les N derniers jours de CHAQUE machine (le live si le simulateur tourne)
    derniere = df.groupBy("machine_id").agg(F.max("heure").alias("derniere_heure"))
    recent = (df.join(derniere, "machine_id")
              .filter((F.col("heure") > F.col("derniere_heure") - F.expr(f"INTERVAL {a.jours} DAYS"))
                      & (F.col("en_arret") == 0))
              .drop("derniere_heure"))

    chemin = ecrire(spark, predire(spark, modele, recent, version, seuil))
    resume = (spark.read.format("delta").load(chemin)
              .filter(F.col("modele_version") == int(version.version)))
    n, alertes = resume.agg(F.count("*"), F.sum(F.when(F.col("alerte") == "oui", 1).otherwise(0))).first()
    print(f"[ML scoring] modèle {NOM_MODELE} v{version.version} ({version.tags.get('algorithme')}), "
          f"seuil {seuil:.3f} : {n} heures-machine dans gold/{TABLE}, dont {alertes} en alerte")
    # Dernière heure scorée de chaque machine, les plus à risque d'abord
    (resume.withColumn("rang", F.row_number().over(Window.partitionBy("machine_id").orderBy(F.desc("heure"))))
     .filter("rang = 1").orderBy(F.desc("probabilite_panne_24h"))
     .select("machine_id", "site", "heure", "probabilite_panne_24h", "alerte").show(10, truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()
