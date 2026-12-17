"""
GOLD : modèle en étoile, KPI de maintenance et cube OLAP (Spark SQL, CUBE / ROLLUP).

Tables produites (toutes dans s3a://gold/, lisibles par le compte bi_ro de Superset) :

  Dimensions   dim_machine, dim_technicien (pseudonymisée), dim_piece, dim_temps
  Fait         fait_interventions (une ligne par intervention, coûts et durée)
  KPI          kpi_machine   : MTBF, MTTR, disponibilité, taux de pannes, coûts par machine
               kpi_rollup    : les mêmes KPI agrégés par ROLLUP(site, ligne, machine)
  Cube         cube_pannes   : CUBE(site, type_machine, type_panne, mois) -> nb pannes, MTTR, coûts

Définitions des KPI (sur la période d'observation = du début de l'historique à maintenant) :
  temps d'arrêt   = somme des durées des interventions CORRECTIVES (une panne = une corrective)
  MTTR            = temps d'arrêt / nombre de pannes                  (temps moyen de réparation)
  MTBF            = (temps observé - temps d'arrêt) / nombre de pannes (temps moyen entre pannes)
  disponibilité   = (temps observé - temps d'arrêt) / temps observé
  taux de pannes  = nombre de pannes par mois (30 jours) de fonctionnement

Ces tables sont petites (quelques milliers d'interventions) : elles sont RECALCULÉES
entièrement à chaque changement des interventions (appel depuis la requête streaming
silver_cdc), et la même fonction sert au job batch d'Airflow (gold/cube_job.py) :
une seule logique.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import config

TABLES_GOLD = ["dim_machine", "dim_technicien", "dim_piece", "dim_temps", "fait_interventions",
               "kpi_machine", "kpi_rollup", "cube_pannes"]

# --- Requêtes Spark SQL (une par table Gold) -----------------------------------------
SQL = {
    "dim_machine": """
        SELECT machine_id, type_machine, site, ligne, date_mise_en_service,
               round(datediff(current_date(), date_mise_en_service) / 365.25, 1) AS age_annees
        FROM silver_machines""",

    # Aucune donnée personnelle : identifiant technique + hash salé du matricule
    "dim_technicien": "SELECT technicien_id, matricule_hash, site FROM silver_techniciens",

    "dim_piece": "SELECT piece_id, libelle, type_panne, cout_unitaire FROM silver_pieces",

    "fait_interventions": """
        SELECT i.intervention_id, i.code_intervention, i.machine_id, i.technicien_id, i.piece_id,
               m.site, m.ligne, m.type_machine,
               i.type_intervention, i.type_panne, i.statut,
               i.date_debut, i.date_fin,
               to_date(i.date_debut) AS date_id,
               date_format(i.date_debut, 'yyyy-MM') AS mois,
               -- intervention en cours : durée comptée jusqu'à maintenant
               round(coalesce(i.duree_min,
                     (unix_timestamp(current_timestamp()) - unix_timestamp(i.date_debut)) / 60.0), 1) AS duree_min,
               i.quantite_pieces, i.cout_main_oeuvre, i.cout_pieces, i.cout_total,
               CASE WHEN i.type_intervention = 'corrective' THEN 1 ELSE 0 END AS est_panne
        FROM silver_interventions i
        LEFT JOIN silver_machines m ON i.machine_id = m.machine_id""",

    "dim_temps": """
        SELECT d AS date_id, year(d) AS annee, quarter(d) AS trimestre, month(d) AS mois_num,
               date_format(d, 'yyyy-MM') AS mois, weekofyear(d) AS semaine,
               date_format(d, 'EEEE') AS jour_semaine, dayofweek(d) IN (1, 7) AS week_end
        FROM (SELECT explode(sequence(min(date_id), current_date(), interval 1 day)) AS d
              FROM gold_fait_interventions)""",

    # Base par machine : temps observé (heures), pannes, arrêt, coûts
    "kpi_machine": """
        WITH periode AS (
            SELECT min(date_debut) AS debut FROM gold_fait_interventions
        ), par_machine AS (
            SELECT machine_id,
                   sum(est_panne) AS nb_pannes,
                   sum(CASE WHEN est_panne = 1 THEN duree_min ELSE 0 END) / 60.0 AS heures_arret,
                   sum(cout_total) AS cout_total,
                   sum(CASE WHEN est_panne = 1 THEN cout_total ELSE 0 END) AS cout_correctif,
                   sum(CASE WHEN est_panne = 0 THEN cout_total ELSE 0 END) AS cout_preventif,
                   sum(1 - est_panne) AS nb_preventives
            FROM gold_fait_interventions GROUP BY machine_id
        )
        SELECT d.machine_id, d.site, d.ligne, d.type_machine, d.age_annees,
               coalesce(p.nb_pannes, 0) AS nb_pannes,
               coalesce(p.nb_preventives, 0) AS nb_preventives,
               round((unix_timestamp(current_timestamp()) - unix_timestamp(pe.debut)) / 3600.0, 1) AS heures_observees,
               round(coalesce(p.heures_arret, 0), 1) AS heures_arret,
               round(p.heures_arret / nullif(p.nb_pannes, 0), 2) AS mttr_h,
               round(((unix_timestamp(current_timestamp()) - unix_timestamp(pe.debut)) / 3600.0
                      - coalesce(p.heures_arret, 0)) / nullif(p.nb_pannes, 0), 1) AS mtbf_h,
               round(1 - coalesce(p.heures_arret, 0)
                     / ((unix_timestamp(current_timestamp()) - unix_timestamp(pe.debut)) / 3600.0), 5) AS disponibilite,
               round(coalesce(p.nb_pannes, 0)
                     / ((unix_timestamp(current_timestamp()) - unix_timestamp(pe.debut)) / (3600.0 * 24 * 30)), 3)
                     AS pannes_par_mois,
               round(coalesce(p.cout_total, 0), 2) AS cout_total,
               round(coalesce(p.cout_correctif, 0), 2) AS cout_correctif,
               round(coalesce(p.cout_preventif, 0), 2) AS cout_preventif
        FROM gold_dim_machine d
        CROSS JOIN periode pe
        LEFT JOIN par_machine p ON d.machine_id = p.machine_id""",

    # ROLLUP : total général -> site -> ligne -> machine. Les KPI agrégés sont recalculés
    # à partir des sommes (on ne fait JAMAIS la moyenne de moyennes).
    "kpi_rollup": """
        SELECT CASE grouping_id(site, ligne, machine_id)
                    WHEN 7 THEN 'total' WHEN 3 THEN 'site' WHEN 1 THEN 'ligne' ELSE 'machine' END AS niveau,
               coalesce(site, 'TOUS') AS site, coalesce(ligne, 'TOUTES') AS ligne,
               coalesce(machine_id, 'TOUTES') AS machine_id,
               count(*) AS nb_machines,
               sum(nb_pannes) AS nb_pannes,
               round(sum(heures_arret) / nullif(sum(nb_pannes), 0), 2) AS mttr_h,
               round((sum(heures_observees) - sum(heures_arret)) / nullif(sum(nb_pannes), 0), 1) AS mtbf_h,
               round(1 - sum(heures_arret) / sum(heures_observees), 5) AS disponibilite,
               round(sum(cout_total), 2) AS cout_total
        FROM gold_kpi_machine
        GROUP BY ROLLUP(site, ligne, machine_id)""",

    # CUBE : toutes les combinaisons de 4 axes d'analyse des pannes (2^4 = 16 regroupements)
    "cube_pannes": """
        SELECT coalesce(site, 'TOUS') AS site,
               coalesce(type_machine, 'TOUS') AS type_machine,
               coalesce(type_panne, 'TOUS') AS type_panne,
               coalesce(mois, 'TOUS') AS mois,
               grouping_id(site, type_machine, type_panne, mois) AS niveau_agregation,
               count(*) AS nb_pannes,
               round(avg(duree_min) / 60.0, 2) AS mttr_h,
               round(sum(duree_min) / 60.0, 1) AS heures_arret,
               round(sum(cout_total), 2) AS cout_total,
               round(avg(cout_total), 2) AS cout_moyen
        FROM gold_fait_interventions
        WHERE est_panne = 1
        GROUP BY CUBE(site, type_machine, type_panne, mois)""",
}


def construire(spark: SparkSession) -> dict[str, int]:
    """(Re)construit toutes les tables Gold du cube à partir de Silver. Renvoie les volumes."""
    for t in config.TABLES_CDC:
        spark.read.format("delta").load(config.table_silver(t)).createOrReplaceTempView(f"silver_{t}")

    volumes = {}
    # Ordre important : les KPI lisent les tables Gold déjà écrites
    for table in ["dim_machine", "dim_technicien", "dim_piece", "fait_interventions", "dim_temps",
                  "kpi_machine", "kpi_rollup", "cube_pannes"]:
        df = spark.sql(SQL[table]).withColumn("logic_version", F.lit(config.logic_version()))
        (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
         .save(config.table_gold(table)))
        relu = spark.read.format("delta").load(config.table_gold(table))
        relu.createOrReplaceTempView(f"gold_{table}")
        volumes[table] = relu.count()
    return volumes

