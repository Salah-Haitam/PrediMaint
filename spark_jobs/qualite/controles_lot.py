"""
CONTRÔLES QUALITÉ BATCH : première tâche du DAG Airflow (Great Expectations, moteur Spark).

À l'entrée de Silver, Great Expectations trie les LIGNES (valides -> Silver, invalides ->
quarantaine). Ici, on vérifie que les TABLES sont saines avant de reconstruire le cube et
de réentraîner le modèle :
  1. Silver capteurs, 7 derniers jours : table non vide, event_id unique, colonnes obligatoires ;
  2. Gold mesures_horaires, 7 derniers jours : nombre de relevés >= 1, moyennes plausibles ;
  3. indicateurs globaux : taux de quarantaine <= 1 %, dernière écriture en Silver < 6 h
     (l'application streaming tourne bien).
Les règles sont dans quality/suites.py. Si une règle échoue, le job sort en erreur :
Airflow réessaie, puis arrête le DAG (le cube et le modèle ne sont pas recalculés sur des
données douteuses).

Lancement : make qualite      (tâche « controles_qualite » du DAG)
Responsable : Haitam SALAH-EDDINE (avec assistant) — orchestration (Phase 5).
"""
from __future__ import annotations

import sys
from datetime import datetime, timezone

import great_expectations as gx
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import config
from quality import suites

JOURS = 7


def valider(spark: SparkSession, df: DataFrame, regles, nom: str) -> list[str]:
    """Valide un DataFrame entier avec une suite ; renvoie les codes des règles en échec."""
    contexte = gx.get_context(mode="ephemeral")
    definition = (contexte.data_sources.add_spark(name=f"lot_{nom}")
                  .add_dataframe_asset(name=nom).add_batch_definition_whole_dataframe("tout"))
    for code, expectation in regles:
        expectation.meta = {"code": code}
    suite = gx.ExpectationSuite(name=f"lot_{nom}", expectations=[e for _, e in regles])
    resultat = definition.get_batch(batch_parameters={"dataframe": df}).validate(suite)
    echecs = []
    for r in resultat.results:
        code = r.expectation_config.meta["code"]
        detail = r.result.get("unexpected_count", r.result.get("observed_value"))
        print(f"  [{'OK' if r.success else 'ÉCHEC'}] {nom:22} {code:28} {'' if r.success else detail}")
        if not r.success:
            echecs.append(f"{nom}:{code}")
    return echecs


def derniere_ecriture(spark: SparkSession, chemin: str) -> datetime:
    ts = DeltaTable.forPath(spark, chemin).history(1).select("timestamp").first()[0]
    return ts.replace(tzinfo=timezone.utc)   # session Spark en UTC


def main() -> None:
    spark = config.session("controles-qualite")
    version = config.logic_version()

    silver = spark.read.format("delta").load(config.table_silver("capteurs")) \
        .filter(F.col("logic_version") == version)
    fin = silver.agg(F.max("event_ts")).first()[0]
    recents = silver.filter(F.col("event_ts") >= F.lit(fin) - F.expr(f"INTERVAL {JOURS} DAYS"))

    mesures = spark.read.format("delta").load(config.table_gold("mesures_horaires")) \
        .filter((F.col("logic_version") == version)
                & (F.col("heure") >= F.lit(fin) - F.expr(f"INTERVAL {JOURS} DAYS")))

    nb_silver = silver.count()
    nb_quarantaine = spark.read.format("delta").load(config.table_quarantaine("capteurs")) \
        .filter(F.col("logic_version") == version).count()
    taux = nb_quarantaine / max(nb_silver + nb_quarantaine, 1)
    maintenant = datetime.now(timezone.utc)
    derniere = max(derniere_ecriture(spark, config.table_silver(t)) for t in ("capteurs", "interventions"))
    age_h = (maintenant - derniere).total_seconds() / 3600
    print(f"[qualité] v{version} : Silver {nb_silver:,} lignes, quarantaine {nb_quarantaine:,} "
          f"({taux:.3%}), dernière écriture Silver il y a {age_h:.1f} h, dernier relevé {fin}")
    indicateurs = spark.createDataFrame([(float(taux), float(age_h))],
                                        "taux_quarantaine double, heures_depuis_derniere_ecriture double")

    echecs = (valider(spark, recents, suites.suite_lot_silver_capteurs(), "silver_capteurs")
              + valider(spark, mesures, suites.suite_lot_gold_mesures(), "gold_mesures_horaires")
              + valider(spark, indicateurs, suites.suite_lot_indicateurs(), "indicateurs"))
    spark.stop()
    if echecs:
        print(f"[qualité] ÉCHEC : {', '.join(echecs)}")
        sys.exit(1)
    print("[qualité] OK : toutes les règles sont respectées")


if __name__ == "__main__":
    main()
