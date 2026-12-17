"""
ÉVALUATION et ENREGISTREMENT d'un entraînement dans le Model Registry MLflow.

Deux étapes, deux tâches du DAG Airflow (ce script n'utilise pas Spark : il ne parle qu'à MLflow) :

  1. evaluer --lot L
     - candidat = le modèle MLlib du lot L qui a le meilleur F1 de VALIDATION ;
     - contrôles de qualité minimale (sur le test, la période jamais vue) :
         AUC de test >= AUC_MIN, et F1 de test > F1 de test de la baseline du même lot ;
     - comparaison avec le champion actuel : le candidat doit faire au moins aussi bien
       en validation (tolérance TOLERANCE_F1, pour qu'un réentraînement à qualité égale
       remplace bien l'ancien modèle par celui qui a vu les données les plus récentes) ;
     - affiche la décision en JSON sur la DERNIÈRE ligne (récupérée par Airflow : XCom).

  2. enregistrer   (décision lue dans la variable d'environnement DECISION, ou --decision)
     - enregistre le modèle du candidat comme nouvelle version de predimaint_panne_24h,
       avec les tags seuil, algorithme, logic_version, test_f1, test_auc, lot ;
     - si la décision est « promouvoir », déplace l'alias « champion » sur cette version ;
       sinon la version reste enregistrée (traçabilité) avec le tag statut=non_promu.

  tout --lot L : les deux à la suite (make ml-train).

Responsable : Haitam SALAH-EDDINE (MLflow + Model Registry).
"""
from __future__ import annotations

import argparse
import json
import os

import mlflow
from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

EXPERIENCE = "predimaint_panne_24h"
NOM_MODELE = "predimaint_panne_24h"
ALIAS = "champion"
AUC_MIN = 0.80          # en dessous, le modèle n'est pas assez fiable pour lever des alertes
TOLERANCE_F1 = 0.01     # écart de F1 de validation toléré face au champion actuel


def _runs_du_lot(client: MlflowClient, lot: str, type_run: str):
    experience = client.get_experiment_by_name(EXPERIENCE)
    if experience is None:
        raise SystemExit(f"expérience MLflow {EXPERIENCE} introuvable : lancer l'entraînement d'abord")
    return client.search_runs([experience.experiment_id],
                              filter_string=f"tags.lot = '{lot}' and tags.type = '{type_run}'")


def _champion_actuel(client: MlflowClient):
    """(version, F1 de validation) du champion actuel, ou (None, None) s'il n'y en a pas."""
    try:
        version = client.get_model_version_by_alias(NOM_MODELE, ALIAS)
    except MlflowException:
        return None, None
    run = client.get_run(version.run_id)
    return version.version, run.data.metrics.get("validation_f1")


def evaluer(lot: str) -> dict:
    client = MlflowClient()
    modeles = _runs_du_lot(client, lot, "modele_mllib")
    baselines = _runs_du_lot(client, lot, "baseline")
    if not modeles or not baselines:
        raise SystemExit(f"lot {lot} incomplet dans MLflow : {len(modeles)} modèle(s), {len(baselines)} baseline")

    candidat = max(modeles, key=lambda r: r.data.metrics["validation_f1"])
    m = candidat.data.metrics
    f1_baseline = baselines[0].data.metrics["test_f1"]
    version_champion, f1_val_champion = _champion_actuel(client)

    raisons = []
    if m["test_auc"] < AUC_MIN:
        raisons.append(f"AUC de test {m['test_auc']:.3f} < {AUC_MIN}")
    if m["test_f1"] <= f1_baseline:
        raisons.append(f"F1 de test {m['test_f1']:.3f} <= baseline {f1_baseline:.3f}")
    if f1_val_champion is not None and m["validation_f1"] < f1_val_champion - TOLERANCE_F1:
        raisons.append(f"F1 de validation {m['validation_f1']:.3f} < champion v{version_champion} "
                       f"({f1_val_champion:.3f}) - {TOLERANCE_F1}")

    return {
        "lot": lot,
        "run_id": candidat.info.run_id,
        "algorithme": candidat.data.tags.get("algorithme", candidat.info.run_name),
        "seuil": round(m["seuil"], 6),
        "validation_f1": round(m["validation_f1"], 4),
        "test_f1": round(m["test_f1"], 4),
        "test_auc": round(m["test_auc"], 4),
        "baseline_test_f1": round(f1_baseline, 4),
        "champion_actuel": version_champion,
        "logic_version": candidat.data.params.get("logic_version"),
        "promouvoir": not raisons,
        "raisons": raisons or ["contrôles réussis"],
    }


def enregistrer(decision: dict) -> str:
    client = MlflowClient()
    version = mlflow.register_model(f"runs:/{decision['run_id']}/modele", NOM_MODELE).version
    for cle in ("seuil", "algorithme", "logic_version", "test_f1", "test_auc", "lot"):
        client.set_model_version_tag(NOM_MODELE, version, cle, str(decision[cle]))
    if decision["promouvoir"]:
        client.set_registered_model_alias(NOM_MODELE, ALIAS, version)
        client.set_model_version_tag(NOM_MODELE, version, "statut", "champion")
        message = f"{NOM_MODELE} version {version} ({decision['algorithme']}) -> alias « {ALIAS} »"
    else:
        client.set_model_version_tag(NOM_MODELE, version, "statut", "non_promu")
        message = (f"{NOM_MODELE} version {version} enregistrée SANS alias "
                   f"(champion inchangé : v{decision['champion_actuel']}) : {'; '.join(decision['raisons'])}")
    print(f"[ML registre] {message}")
    return version


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("etape", choices=["evaluer", "enregistrer", "tout"])
    parser.add_argument("--lot")
    parser.add_argument("--decision", default=os.environ.get("DECISION"))
    args = parser.parse_args()

    if args.etape in ("evaluer", "tout"):
        if not args.lot:
            parser.error("--lot est obligatoire pour evaluer")
        decision = evaluer(args.lot)
        if args.etape == "tout":
            enregistrer(decision)
        # Dernière ligne = décision en JSON (XCom de la tâche Airflow « evaluation »)
        print(json.dumps(decision, ensure_ascii=False))
    else:
        if not args.decision:
            parser.error("décision manquante (--decision ou variable DECISION)")
        enregistrer(json.loads(args.decision))


if __name__ == "__main__":
    main()
