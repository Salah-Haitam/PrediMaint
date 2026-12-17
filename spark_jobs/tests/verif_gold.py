"""
Test de la couche GOLD (Phase 3).

  1. Cube : 16 regroupements (2^4) et total = somme des sites = nombre de pannes du fait.
  2. ROLLUP : 1 total, 3 sites, 9 lignes, 100 machines ; KPI agrégés cohérents (pas de moyenne de moyennes).
  3. KPI : disponibilité dans [0, 1], MTTR proche de la durée moyenne des pannes générées.
  4. Agrégats horaires de l'historique : la somme des relevés = Silver (MERGE exact), et
     moyenne d'une heure prise au hasard = moyenne recalculée depuis Silver.
  5. Live (watermark) : seules des heures CLOSES sont écrites.

Lancement : make verif-gold      Code retour 1 si un contrôle échoue.
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
import sys

from pyspark.sql import functions as F

from common import config

spark = config.session("verif-gold")
v = config.logic_version()
echecs = []


def controle(nom, ok, detail):
    print(f"  [{'OK' if ok else 'ÉCHEC'}] {nom} : {detail}")
    if not ok:
        echecs.append(nom)


def gold(t):
    return spark.read.format("delta").load(config.table_gold(t))


print("Cube et ROLLUP")
fait = gold("fait_interventions")
nb_pannes = fait.filter("est_panne = 1").count()
cube = gold("cube_pannes")
controle("cube : 16 regroupements", cube.select("niveau_agregation").distinct().count() == 16,
         f"{cube.select('niveau_agregation').distinct().count()} niveaux, {cube.count()} lignes")
total = cube.filter("niveau_agregation = 15").first()["nb_pannes"]
par_site = cube.filter("niveau_agregation = 7").agg(F.sum("nb_pannes")).first()[0]
controle("cube : total = somme des sites = fait", total == par_site == nb_pannes,
         f"total {total}, sites {par_site}, fait {nb_pannes}")

rollup = gold("kpi_rollup")
niveaux = {r["niveau"]: r["count"] for r in rollup.groupBy("niveau").count().collect()}
controle("rollup : 1 / 3 / 9 / 100", niveaux == {"total": 1, "site": 3, "ligne": 9, "machine": 100}, str(niveaux))
t = rollup.filter("niveau = 'total'").first()
km = gold("kpi_machine")
s = km.agg(F.sum("nb_pannes").alias("p"), F.sum("heures_arret").alias("a")).first()
controle("rollup : MTTR total = arrêt total / pannes totales",
         t["nb_pannes"] == s["p"] and abs(t["mttr_h"] - s["a"] / s["p"]) < 0.01,
         f"MTTR {t['mttr_h']} h, MTBF {t['mtbf_h']} h, disponibilité {t['disponibilite']:.4f}")
hors = km.filter((F.col("disponibilite") < 0) | (F.col("disponibilite") > 1)).count()
controle("disponibilité dans [0, 1]", hors == 0, f"{hors} machine(s) hors bornes")
controle("MTTR plausible (pannes générées : 186 min en moyenne)", 2.5 <= t["mttr_h"] <= 3.7, f"{t['mttr_h']} h")

print("Agrégats horaires (gold/mesures_horaires)")
mh = gold("mesures_horaires").filter(F.col("logic_version") == v)
silver = spark.read.format("delta").load(config.table_silver("capteurs")).filter(F.col("logic_version") == v)
hist_g = mh.filter(F.col("source") == config.TOPIC_HISTORIQUE)
n_g = hist_g.agg(F.sum("nb_releves")).first()[0] or 0
n_s = silver.filter(F.col("source") == config.TOPIC_HISTORIQUE).count()
controle("historique : relevés Gold = Silver", n_g == n_s, f"gold {n_g} / silver {n_s} ({hist_g.count()} heures-machine)")
cle = hist_g.select("machine_id", "heure", "temperature_c_moyenne", "vibration_mm_s_ecart_type") \
    .orderBy(F.rand(7)).first()
if cle:
    ref = (silver.filter((F.col("machine_id") == cle["machine_id"])
                         & (F.col("event_ts") >= cle["heure"])
                         & (F.col("event_ts") < cle["heure"] + F.expr("INTERVAL 1 HOUR")))
           .agg(F.avg("temperature_c").alias("m"), F.stddev("vibration_mm_s").alias("e")).first())
    ok = abs(ref["m"] - cle["temperature_c_moyenne"]) < 1e-3 and \
        (ref["e"] is None or abs(ref["e"] - cle["vibration_mm_s_ecart_type"]) < 1e-3)
    controle("moyenne / écart-type exacts", ok,
             f"{cle['machine_id']} {cle['heure']} : moyenne {cle['temperature_c_moyenne']} vs {ref['m']:.4f}")

live = mh.filter(F.col("source") == config.TOPIC_LIVE)
nb_live = live.count()
if nb_live:
    derniere = live.agg(F.max("heure")).first()[0]
    ouverte = live.filter(F.col("heure") + F.expr("INTERVAL 70 MINUTES") > F.current_timestamp()).count()
    controle("live : uniquement des heures closes (watermark 10 min)", ouverte == 0,
             f"{nb_live} heures-machine, dernière heure écrite {derniere}")
else:
    print("  (info) aucune heure live encore close : il faut ~1 h 10 de flux live")

spark.stop()
print("\nRÉSULTAT :", "OK" if not echecs else f"ÉCHEC ({', '.join(echecs)})")
sys.exit(1 if echecs else 0)
