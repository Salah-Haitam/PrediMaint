"""
ENTRAÎNEMENT et COMPARAISON des modèles « panne dans les 24 h » (Spark MLlib + MLflow).

Étapes :
  1. Données : gold/features_ml, historique uniquement, hors heures en arrêt, et avec au
     moins une semaine d'historique de la machine (pour les z-scores sur 168 h).
  2. Découpage TEMPOREL en 3 périodes (jamais aléatoire : on prédit le futur avec le passé) :
        train       : avant le 01/06/2026
        validation  : 02/06/2026 -> 31/08/2026   (choix du seuil, choix du champion)
        test        : à partir du 02/09/2026     (évaluation finale, UNE seule fois)
     Un jour d'écart entre deux périodes : le label regarde 24 h en avant, sans cet
     écart les dernières heures du train « verraient » le début de la validation.
  3. Déséquilibre (≈ 3 % de positifs) : sous-échantillonnage des négatifs du TRAIN
     (30 %, pour tenir dans 1 Go d'executor) + poids de classe (weightCol) qui
     rééquilibrent positifs et négatifs. Validation et test gardent la vraie proportion.
  4. Trois approches comparées avec les MÊMES métriques :
        baseline   : règle simple, seuil sur l'écart d'un capteur à sa semaine habituelle
        LR         : régression logistique (variables standardisées)
        GBT        : gradient boosted trees
  5. Seuil de décision : celui qui MAXIMISE LE F1 SUR LA VALIDATION. Le test ne sert
     qu'à mesurer le résultat final avec ce seuil figé.
  6. MLflow : paramètres, métriques (AUC, AUC-PR, F1, rappel, précision, seuil),
     matrices de confusion, importance des variables du GBT ; le meilleur modèle (F1 de
     validation) est enregistré dans le Model Registry avec l'alias « champion ».

Lancement : make ml-train      (après make ml-features)
Responsable : Haitam SALAH-EDDINE (avec assistant) — modèle 1 prévu pour Chouaib IKTACHE,
modèle 2 et comparaison prévus pour Rim ZAKI, MLflow/Registry : Haitam SALAH-EDDINE.
"""
from __future__ import annotations

import json
import time

import mlflow
import mlflow.spark
import numpy as np
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from scipy.stats import rankdata

from common import config
from ml import features

EXPERIENCE = "predimaint_panne_24h"
NOM_MODELE = "predimaint_panne_24h"
DEBUT_VALIDATION = "2026-06-01"
DEBUT_TEST = "2026-09-01"
TAUX_NEGATIFS_TRAIN = 0.30
SEED = 42


# ---------------------------------------------------------------------------------------
# Données
# ---------------------------------------------------------------------------------------
def charger(spark: SparkSession) -> dict[str, DataFrame]:
    feats = features.colonnes_features()
    df = (spark.read.format("delta").load(config.table_gold(features.TABLE))
          .filter((F.col("source") == config.TOPIC_HISTORIQUE) & (F.col("en_arret") == 0)
                  & (F.col("nb_heures_passees") >= 168))
          .fillna(0.0, subset=feats))          # écart-type nul / lag absent -> 0
    un_jour = F.expr("INTERVAL 1 DAY")
    val_debut, test_debut = F.lit(DEBUT_VALIDATION).cast("timestamp"), F.lit(DEBUT_TEST).cast("timestamp")
    train = df.filter(F.col("heure") < val_debut)
    val = df.filter((F.col("heure") >= val_debut + un_jour) & (F.col("heure") < test_debut))
    test = df.filter(F.col("heure") >= test_debut + un_jour)

    # Sous-échantillonnage des négatifs du train + poids de classe
    train = train.filter((F.col("label") == 1) | (F.rand(SEED) < TAUX_NEGATIFS_TRAIN))
    n_pos, n_tot = train.agg(F.sum("label"), F.count("*")).first()
    poids_pos = (n_tot - n_pos) / n_pos
    train = train.withColumn("poids", F.when(F.col("label") == 1, F.lit(poids_pos)).otherwise(1.0))
    return {"train": train.cache(), "validation": val.cache(), "test": test.cache(),
            "poids_positifs": poids_pos}


# ---------------------------------------------------------------------------------------
# Métriques (calculées en numpy sur (probabilité, label), identiques pour les 3 approches)
# ---------------------------------------------------------------------------------------
def auc_roc(p: np.ndarray, y: np.ndarray) -> float:
    """AUC = probabilité qu'un positif tiré au hasard ait un score plus haut qu'un négatif."""
    rangs = rankdata(p)
    n_pos, n_neg = y.sum(), len(y) - y.sum()
    return float((rangs[y == 1].sum() - n_pos * (n_pos + 1) / 2) / (n_pos * n_neg))


def auc_pr(p: np.ndarray, y: np.ndarray) -> float:
    """Aire sous la courbe précision-rappel (average precision) : sensible au déséquilibre."""
    ordre = np.argsort(-p)
    y_tri = y[ordre]
    tp = np.cumsum(y_tri)
    precision = tp / np.arange(1, len(y) + 1)
    return float((precision * y_tri).sum() / max(y.sum(), 1))


def matrice(p: np.ndarray, y: np.ndarray, seuil: float) -> dict[str, int]:
    pred = p >= seuil
    return {"vrais_positifs": int((pred & (y == 1)).sum()), "faux_positifs": int((pred & (y == 0)).sum()),
            "faux_negatifs": int((~pred & (y == 1)).sum()), "vrais_negatifs": int((~pred & (y == 0)).sum())}


def scores(p: np.ndarray, y: np.ndarray, seuil: float) -> dict[str, float]:
    m = matrice(p, y, seuil)
    tp, fp, fn, tn = m["vrais_positifs"], m["faux_positifs"], m["faux_negatifs"], m["vrais_negatifs"]
    precision = tp / (tp + fp) if tp + fp else 0.0
    rappel = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * rappel / (precision + rappel) if precision + rappel else 0.0
    return {"auc": auc_roc(p, y), "auc_pr": auc_pr(p, y), "f1": f1, "precision": precision,
            "rappel": rappel, "accuracy": (tp + tn) / len(y),
            # Un « modèle » qui ne prédit JAMAIS de panne a cette accuracy : d'où son inutilité
            "accuracy_modele_jamais_panne": float((y == 0).mean())}


def meilleur_seuil(p: np.ndarray, y: np.ndarray) -> float:
    """Seuil qui maximise le F1 (à appeler sur la VALIDATION uniquement)."""
    candidats = np.unique(np.quantile(p, np.linspace(0.50, 0.999, 400)))
    f1s = [scores_rapides(p, y, s) for s in candidats]
    return float(candidats[int(np.argmax(f1s))])


def scores_rapides(p, y, s) -> float:
    pred = p >= s
    tp = (pred & (y == 1)).sum()
    return 2 * tp / (pred.sum() + y.sum()) if pred.sum() + y.sum() else 0.0


def proba_label(df: DataFrame, col_score: str) -> tuple[np.ndarray, np.ndarray]:
    lignes = df.select(F.col(col_score).cast("double").alias("p"), "label").toPandas()
    return lignes["p"].to_numpy(), lignes["label"].to_numpy().astype(int)


# ---------------------------------------------------------------------------------------
# Modèles
# ---------------------------------------------------------------------------------------
def pipeline(modele: str) -> Pipeline:
    feats = features.colonnes_features()
    etapes = [StringIndexer(inputCol="type_machine", outputCol="type_idx", handleInvalid="keep"),
              OneHotEncoder(inputCols=["type_idx"], outputCols=["type_vec"]),
              VectorAssembler(inputCols=feats + ["type_vec"], outputCol="x", handleInvalid="keep")]
    if modele == "regression_logistique":
        etapes += [StandardScaler(inputCol="x", outputCol="x_std", withMean=True),
                   LogisticRegression(featuresCol="x_std", labelCol="label", weightCol="poids",
                                      regParam=0.01, elasticNetParam=0.0, maxIter=100)]
    else:
        etapes += [GBTClassifier(featuresCol="x", labelCol="label", weightCol="poids", maxIter=60,
                                 maxDepth=5, stepSize=0.1, subsamplingRate=0.8, seed=SEED)]
    return Pipeline(stages=etapes)


PARAMS = {
    "regression_logistique": {"regParam": 0.01, "elasticNetParam": 0.0, "maxIter": 100, "standardisation": True},
    "gbt": {"maxIter": 60, "maxDepth": 5, "stepSize": 0.1, "subsamplingRate": 0.8},
}


def evaluer_et_journaliser(nom: str, val_p, val_y, test_p, test_y, params: dict) -> dict:
    """Seuil choisi sur la validation, appliqué tel quel au test ; tout est loggé dans MLflow."""
    seuil = meilleur_seuil(val_p, val_y)
    res = {"seuil": seuil, "validation": scores(val_p, val_y, seuil), "test": scores(test_p, test_y, seuil)}
    mlflow.log_params(params)
    mlflow.log_metric("seuil", seuil)
    for periode in ("validation", "test"):
        for k, v in res[periode].items():
            mlflow.log_metric(f"{periode}_{k}", v)
    mlflow.log_dict({"seuil": seuil, "validation": matrice(val_p, val_y, seuil),
                     "test": matrice(test_p, test_y, seuil)}, "matrice_confusion.json")
    v, t = res["validation"], res["test"]
    print(f"[ML] {nom:22} seuil={seuil:.3f} | VALIDATION auc={v['auc']:.3f} f1={v['f1']:.3f} "
          f"| TEST auc={t['auc']:.3f} auc_pr={t['auc_pr']:.3f} f1={t['f1']:.3f} "
          f"précision={t['precision']:.3f} rappel={t['rappel']:.3f}")
    return res


def preparer_mlflow_spark(spark: SparkSession) -> None:
    """mlflow.spark copie le modèle via le système de fichiers Hadoop PAR DÉFAUT (file:/// ici),
    qui n'est pas partagé avec l'executor. On le fait pointer sur le bucket MinIO mlflow : le
    modèle transite par s3a://mlflow/tmp, lisible par le driver ET par les executors."""
    spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "s3a://mlflow")


def main() -> None:
    spark = config.session("ml-entrainement")
    preparer_mlflow_spark(spark)
    mlflow.set_experiment(EXPERIENCE)
    d = charger(spark)
    tailles = {k: d[k].count() for k in ("train", "validation", "test")}
    positifs = {k: d[k].agg(F.sum("label")).first()[0] for k in ("train", "validation", "test")}
    print(f"[ML] tailles {tailles} ; positifs {positifs} ; poids des positifs {d['poids_positifs']:.1f}")
    communs = {"logic_version": config.logic_version(), "debut_validation": DEBUT_VALIDATION,
               "debut_test": DEBUT_TEST, "taux_negatifs_train": TAUX_NEGATIFS_TRAIN,
               "poids_positifs": round(d["poids_positifs"], 2), "horizon_h": features.HORIZON_H,
               "nb_features": len(features.colonnes_features()) + 1,
               **{f"lignes_{k}": v for k, v in tailles.items()}}
    resultats = {}

    # --- 1. Baseline : seuil sur l'écart d'UN capteur à sa semaine habituelle -------------
    with mlflow.start_run(run_name="baseline_regle"):
        mlflow.set_tag("type", "baseline")
        # Pour chaque capteur, on teste « hausse anormale » (+z) et « baisse anormale » (-z) ;
        # on garde la règle qui sépare le mieux les classes SUR LA VALIDATION.
        candidats = [(f"{c}_z_168h", signe) for c in features.CAPTEURS for signe in (1, -1)]
        val_z = {col: proba_label(d["validation"], col) for col, _ in candidats}
        col, signe = max(candidats, key=lambda cs: auc_roc(cs[1] * val_z[cs[0]][0], val_z[cs[0]][1]))
        vp, vy = val_z[col]
        tp_, ty = proba_label(d["test"], col)
        regle = f"{'' if signe > 0 else '-'}{col} >= seuil"
        resultats["baseline"] = evaluer_et_journaliser(
            f"baseline ({regle})", signe * vp, vy, signe * tp_, ty, {**communs, "regle": regle})

    # --- 2 et 3. Modèles MLlib -------------------------------------------------------------
    runs = {}
    for nom in ("regression_logistique", "gbt"):
        with mlflow.start_run(run_name=nom) as run:
            mlflow.set_tag("type", "modele_mllib")
            t = time.time()
            modele = pipeline(nom).fit(d["train"])
            duree = time.time() - t
            mlflow.log_metric("duree_entrainement_s", duree)
            proba = lambda df: modele.transform(df).withColumn("p", vector_to_array("probability")[1])
            vp, vy = proba_label(proba(d["validation"]), "p")
            tp_, ty = proba_label(proba(d["test"]), "p")
            resultats[nom] = evaluer_et_journaliser(nom, vp, vy, tp_, ty, {**communs, **PARAMS[nom]})

            if nom == "gbt":
                noms = features.colonnes_features() + [f"type_machine_{i}" for i in range(
                    modele.stages[-1].numFeatures - len(features.colonnes_features()))]
                imp = modele.stages[-1].featureImportances.toArray()
                classement = sorted(zip(noms, imp.tolist()), key=lambda x: -x[1])
                mlflow.log_dict({n: round(v, 5) for n, v in classement}, "importance_variables.json")
                mlflow.log_text("variable,importance\n" + "\n".join(f"{n},{v:.5f}" for n, v in classement),
                                "importance_variables.csv")
                print("[ML] GBT - 10 variables les plus importantes :",
                      ", ".join(f"{n} ({v:.3f})" for n, v in classement[:10]))

            mlflow.spark.log_model(modele, "modele", dfs_tmpdir=f"s3a://mlflow/tmp/{run.info.run_id}")
            runs[nom] = run.info.run_id

    # --- 4. Champion : meilleur F1 de VALIDATION (le test n'intervient pas dans le choix) ---
    champion = max(runs, key=lambda n: resultats[n]["validation"]["f1"])
    version = mlflow.register_model(f"runs:/{runs[champion]}/modele", NOM_MODELE).version
    client = MlflowClient()
    client.set_registered_model_alias(NOM_MODELE, "champion", version)
    for k, v in {"seuil": resultats[champion]["seuil"], "algorithme": champion,
                 "logic_version": config.logic_version(),
                 "test_f1": round(resultats[champion]["test"]["f1"], 4),
                 "test_auc": round(resultats[champion]["test"]["auc"], 4)}.items():
        client.set_model_version_tag(NOM_MODELE, version, k, str(v))
    print(f"[ML] champion = {champion} -> {NOM_MODELE} version {version} (alias « champion »)")
    print("[ML] RESUME " + json.dumps({k: {"seuil": round(r["seuil"], 4),
                                            **{f"test_{m}": round(r["test"][m], 4)
                                               for m in ("auc", "auc_pr", "f1", "precision", "rappel")}}
                                        for k, r in resultats.items()}))
    spark.stop()


if __name__ == "__main__":
    main()
