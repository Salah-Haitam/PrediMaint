"""
FEATURES ML : une ligne = (machine, heure), construite à partir de gold/mesures_horaires.

Question prédictive : à la FIN de l'heure h (instant t0 = h + 1 h), la machine va-t-elle
tomber en panne dans les 24 heures suivantes ? -> label = 1 si une panne (intervention
corrective) commence dans ]t0, t0 + 24 h].

RÈGLE ANTI-FUITE : toutes les features ne regardent que le PASSÉ et l'heure h elle-même.
  - fenêtres glissantes Window.rowsBetween(-(N-1), 0) : les N dernières heures observées,
    heure courante comprise, jamais une heure future ;
  - lags (lag 1, 3, 6 h) : valeurs passées ;
  - « heures depuis la dernière panne » : seulement les pannes TERMINÉES avant t0.
  Le label, lui, regarde le futur : c'est normal, c'est ce qu'on veut prédire, et il
  n'entre jamais dans les features.

Les heures où la machine est EN PANNE OU EN RÉPARATION (l'heure chevauche une
intervention corrective) sont marquées en_arret = 1 et exclues de l'entraînement :
on ne prédit pas une panne déjà en cours.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common import config

CAPTEURS = ["temperature_c", "vibration_mm_s", "pression_bar", "vitesse_tr_min"]
HORIZON_H = 24
TABLE = "features_ml"


def _fenetre(n: int) -> Window:
    """Les n dernières heures observées de la machine, heure courante comprise (passé seulement)."""
    return Window.partitionBy("machine_id").orderBy("heure").rowsBetween(-(n - 1), 0)


def colonnes_features() -> list[str]:
    """Liste ordonnée des variables explicatives numériques (hors type de machine)."""
    cols = ["nb_releves", "age_annees", "heures_depuis_derniere_panne"]
    for c in CAPTEURS:
        cols += [f"{c}_moy", f"{c}_ecart_type", f"{c}_moy_6h", f"{c}_moy_24h", f"{c}_std_24h",
                 f"{c}_lag1", f"{c}_lag3", f"{c}_tendance_6h", f"{c}_z_168h"]
    return cols


def mesures_par_heure(spark: SparkSession, jusqu_a: str | None = None, depuis=None) -> DataFrame:
    """Une ligne par (machine, heure) depuis gold/mesures_horaires, version de logique courante.
    jusqu_a : ne garder que les mesures jusqu'à cette heure (sert au test anti-fuite :
    les features d'une heure ne doivent pas changer quand on retire les données futures).
    depuis : expression Spark, ne garder que les heures postérieures (scoring de démonstration)."""
    mesures = spark.read.format("delta").load(config.table_gold("mesures_horaires"))
    if jusqu_a:
        mesures = mesures.filter(F.col("heure") <= F.lit(jusqu_a).cast("timestamp"))
    if depuis is not None:
        mesures = mesures.filter(F.col("heure") >= depuis)
    return (mesures
            .filter(F.col("logic_version") == config.logic_version())
            # Une heure peut exister côté historique ET live (jamais en pratique) : on agrège
            .groupBy("machine_id", "heure")
            .agg(F.sum("nb_releves").alias("nb_releves"),
                 *[F.avg(f"{c}_moyenne").alias(f"{c}_moy") for c in CAPTEURS],
                 *[F.avg(f"{c}_ecart_type").alias(f"{c}_ecart_type") for c in CAPTEURS],
                 F.max("source").alias("source")))


def construire(spark: SparkSession, jusqu_a: str | None = None, mesures: DataFrame | None = None) -> DataFrame:
    """Features de chaque (machine, heure). mesures : lignes horaires déjà préparées (colonnes de
    mesures_par_heure) ; par défaut, tout gold/mesures_horaires. Le scoring de démonstration
    (scoring_demo.py) passe ici les dernières heures + l'heure en cours : MÊME logique de features."""
    v = config.logic_version()
    if mesures is None:
        mesures = mesures_par_heure(spark, jusqu_a)

    ordre = Window.partitionBy("machine_id").orderBy("heure")
    df = mesures
    for c in CAPTEURS:
        m = F.col(f"{c}_moy")
        df = (df
              .withColumn(f"{c}_moy_6h", F.avg(m).over(_fenetre(6)))
              .withColumn(f"{c}_moy_24h", F.avg(m).over(_fenetre(24)))
              .withColumn(f"{c}_std_24h", F.stddev(m).over(_fenetre(24)))
              .withColumn(f"{c}_lag1", F.lag(m, 1).over(ordre))
              .withColumn(f"{c}_lag3", F.lag(m, 3).over(ordre))
              .withColumn(f"{c}_tendance_6h", m - F.lag(m, 6).over(ordre))
              # Écart au comportement habituel de LA machine sur sa dernière semaine (168 h)
              .withColumn(f"{c}_z_168h", (m - F.avg(m).over(_fenetre(168)))
                          / F.stddev(m).over(_fenetre(168))))
    df = df.withColumn("nb_heures_passees", F.count("*").over(_fenetre(168)))

    # --- Pannes : label, exclusion des heures en arrêt, temps depuis la dernière panne ---
    pannes = (spark.read.format("delta").load(config.table_gold("fait_interventions"))
              .filter("est_panne = 1")
              .select("machine_id", F.col("date_debut").alias("p_debut"),
                      F.coalesce("date_fin", F.current_timestamp()).alias("p_fin")))
    t0 = F.col("heure") + F.expr("INTERVAL 1 HOUR")
    lien = (df.select("machine_id", "heure").join(pannes, "machine_id")
            .groupBy("machine_id", "heure")
            .agg(
                # label : une panne commence dans ]t0, t0 + 24 h]
                F.max(((F.col("p_debut") > t0)
                       & (F.col("p_debut") <= t0 + F.expr(f"INTERVAL {HORIZON_H} HOURS"))).cast("int")).alias("label"),
                # l'heure [h, h+1[ chevauche un arrêt [début, fin[ : machine en panne / en réparation
                F.max(((F.col("p_debut") < t0) & (F.col("p_fin") > F.col("heure"))).cast("int")).alias("en_arret"),
                # fin de la dernière panne TERMINÉE avant t0 (passé uniquement)
                F.max(F.when(F.col("p_fin") <= t0, F.col("p_fin"))).alias("derniere_fin")))
    df = (df.join(lien, ["machine_id", "heure"], "left")
          .fillna({"label": 0, "en_arret": 0})
          .withColumn("heures_depuis_derniere_panne",
                      F.coalesce((F.unix_timestamp(t0) - F.unix_timestamp("derniere_fin")) / 3600.0,
                                 F.lit(24.0 * 365)))    # aucune panne connue : « très longtemps »
          .drop("derniere_fin"))

    machines = spark.read.format("delta").load(config.table_gold("dim_machine")) \
        .select("machine_id", "type_machine", "site", "age_annees")
    return (df.join(machines, "machine_id", "left")
            .withColumn("logic_version", F.lit(v)))


def ecrire(spark: SparkSession) -> int:
    df = construire(spark)
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .save(config.table_gold(TABLE)))
    return spark.read.format("delta").load(config.table_gold(TABLE)).count()


if __name__ == "__main__":
    s = config.session("ml-features")
    n = ecrire(s)
    f = s.read.format("delta").load(config.table_gold(TABLE))
    print(f"[ML features] {n} lignes machine-heure dans gold/{TABLE}")
    f.groupBy("source").agg(F.count("*").alias("lignes"), F.avg("label").alias("taux_positifs"),
                            F.sum("en_arret").alias("heures_en_arret")).show()
    s.stop()
