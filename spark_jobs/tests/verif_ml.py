"""
Test de la Phase 4 (ML).

  1. ANTI-FUITE : les features calculées avec les données coupées à une date T sont
     IDENTIQUES, à l'heure T, à celles calculées avec toutes les données. Si une feature
     utilisait le futur, elle changerait quand on retire le futur.
  2. Label : ≈ 3 % de positifs ; les heures en arrêt sont marquées (exclues de l'entraînement).
  3. Découpage : train < validation < test, sans chevauchement (un jour d'écart).
  4. Registre MLflow : alias « champion » présent, avec son seuil.
  5. Table gold/predictions : colonnes attendues, probabilités dans [0, 1], alerte oui/non.

Lancement : make verif-ml      Code retour 1 si un contrôle échoue.
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
import sys

from mlflow.tracking import MlflowClient
from pyspark.sql import functions as F

from common import config
from ml import entrainement, features

spark = config.session("verif-ml")
echecs = []


def controle(nom, ok, detail):
    print(f"  [{'OK' if ok else 'ÉCHEC'}] {nom} : {detail}")
    if not ok:
        echecs.append(nom)


print("Features")
T = "2026-03-15 12:00:00"
feats = features.colonnes_features()
cles = ["machine_id", "heure"]
complet = features.construire(spark).filter(F.col("heure") == F.lit(T).cast("timestamp")).select(*cles, *feats)
coupe = features.construire(spark, jusqu_a=T).filter(F.col("heure") == F.lit(T).cast("timestamp")) \
    .select(*cles, *[F.col(c).alias(f"{c}__coupe") for c in feats])
j = complet.join(coupe, cles)
nb = j.count()
diff = j.filter(" OR ".join(
    f"NOT ({c} <=> {c}__coupe OR abs({c} - {c}__coupe) < 1e-9)" for c in feats)).count()
controle("aucune feature ne dépend du futur", nb > 0 and diff == 0,
         f"{nb} machines comparées à {T}, {diff} différence(s) sur {len(feats)} features")

f = spark.read.format("delta").load(config.table_gold(features.TABLE))
taux, arret = f.filter(F.col("source") == config.TOPIC_HISTORIQUE).agg(
    F.avg("label"), F.sum("en_arret")).first()
controle("taux de positifs ≈ 3 %", 0.02 <= taux <= 0.04, f"{taux:.2%}, {arret} heures en arrêt marquées")

print("Découpage temporel")
d = entrainement.charger(spark)
bornes = {k: d[k].agg(F.min("heure"), F.max("heure")).first() for k in ("train", "validation", "test")}
ordre = bornes["train"][1] < bornes["validation"][0] and bornes["validation"][1] < bornes["test"][0]
controle("train < validation < test", ordre,
         " | ".join(f"{k} {b[0]:%Y-%m-%d} → {b[1]:%Y-%m-%d}" for k, b in bornes.items()))
controle("aucune heure en arrêt dans le train", d["train"].filter("en_arret = 1").count() == 0, "filtre en_arret = 0")

print("MLflow et prédictions")
v = MlflowClient().get_model_version_by_alias(entrainement.NOM_MODELE, "champion")
controle("alias « champion »", "seuil" in v.tags,
         f"{entrainement.NOM_MODELE} v{v.version} ({v.tags.get('algorithme')}), seuil {v.tags.get('seuil')}")
p = spark.read.format("delta").load(config.table_gold("predictions"))
attendues = {"machine_id", "heure", "probabilite_panne_24h", "alerte", "modele_version"}
hors = p.filter((F.col("probabilite_panne_24h") < 0) | (F.col("probabilite_panne_24h") > 1)
                | ~F.col("alerte").isin("oui", "non")).count()
controle("gold/predictions conforme", attendues <= set(p.columns) and hors == 0 and p.count() > 0,
         f"{p.count()} lignes, {p.filter(F.col('alerte') == 'oui').count()} alertes, {hors} valeur(s) invalide(s)")

spark.stop()
print("\nRÉSULTAT :", "OK" if not echecs else f"ÉCHEC ({', '.join(echecs)})")
sys.exit(1 if echecs else 0)
