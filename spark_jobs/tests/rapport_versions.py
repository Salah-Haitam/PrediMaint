"""
Rapport COMPARATIF par version de logique (démonstration du rejeu Kappa).

Pour chaque logic_version présente dans le lakehouse :
  - lignes Silver capteurs (historique) et lignes en quarantaine, par type de rejet ;
  - heures agrégées en Gold (mesures_horaires) et relevés comptés ;
Puis les KPI globaux Gold (version courante).

Lancement : make replay-rapport
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
from pyspark.sql import functions as F

from common import config

spark = config.session("rapport-versions")


def lire(chemin):
    try:
        return spark.read.format("delta").load(chemin)
    except Exception:
        return None


silver = lire(config.table_silver("capteurs"))
quar = lire(config.table_quarantaine("capteurs"))
gold = lire(config.table_gold("mesures_horaires"))

print(f"\nLOGIC_VERSION courante : {config.logic_version()}\n")
print(f"{'version':>7} {'silver (hist.)':>15} {'quarantaine':>12} {'heures gold':>12} {'relevés gold':>13}  rejets par type")
versions = sorted(r["logic_version"] for r in silver.select("logic_version").distinct().collect())
for v in versions:
    s = silver.filter((F.col("logic_version") == v) & (F.col("source") == config.TOPIC_HISTORIQUE)).count()
    qv = quar.filter((F.col("logic_version") == v) & (F.col("source") == config.TOPIC_HISTORIQUE))
    types = {r["t"]: r["count"] for r in qv.select(F.explode(F.split("raison_rejet", ";")).alias("r"))
             .select(F.split("r", ":")[0].alias("t")).groupBy("t").count().collect()}
    if gold is not None:
        g = gold.filter((F.col("logic_version") == v) & (F.col("source") == config.TOPIC_HISTORIQUE))
        heures, releves = g.count(), (g.agg(F.sum("nb_releves")).first()[0] or 0)
    else:
        heures = releves = 0
    print(f"{v:>7} {s:>15} {qv.count():>12} {heures:>12} {releves:>13}  {dict(sorted(types.items()))}")

kpi = lire(config.table_gold("kpi_rollup"))
if kpi is not None:
    print("\nKPI Gold (ROLLUP, niveaux total et site) :")
    (kpi.filter(F.col("niveau").isin("total", "site"))
     .select("niveau", "site", "nb_machines", "nb_pannes", "mttr_h", "mtbf_h", "disponibilite", "cout_total")
     .orderBy("niveau", "site").show(truncate=False))
spark.stop()
