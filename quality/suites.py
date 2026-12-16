"""
Suites Great Expectations de l'entrée de Silver.

Une « suite » = une liste de règles. Chaque règle associe :
  - un CODE de rejet lisible (écrit dans la colonne raison_rejet de la quarantaine) ;
  - une expectation Great Expectations qui la vérifie.

Ce fichier ne contient QUE les règles métier : le moteur qui les exécute dans
foreachBatch est spark_jobs/silver/validation.py. Pour changer une règle (par
exemple une plage de température), on modifie ce fichier puis on incrémente
LOGIC_VERSION (rejeu Kappa : Silver est reconstruit avec la nouvelle règle).

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
from __future__ import annotations

import great_expectations as gx

# Plages « physiquement possibles » (docs/contrats_donnees.md §1).
# Une valeur hors de ces plages est une erreur de capteur, pas une dégradation.
PLAGES_CAPTEURS = {
    "temperature_c": (0.0, 200.0),
    "vibration_mm_s": (0.0, 50.0),
    "pression_bar": (0.0, 300.0),
    "vitesse_tr_min": (0.0, 5000.0),
}

STATUTS_INTERVENTION = ["en_cours", "terminee"]
TYPES_INTERVENTION = ["corrective", "preventive"]


def suite_capteurs(machines_connues: list[str]) -> list[tuple[str, object]]:
    """Règles d'un relevé capteur. machines_connues = référentiel lu dans le CDC."""
    regles: list[tuple[str, object]] = [
        ("event_ts_manquant", gx.expectations.ExpectColumnValuesToNotBeNull(column="event_ts")),
        ("machine_inconnue", gx.expectations.ExpectColumnValuesToBeInSet(
            column="machine_id", value_set=machines_connues)),
    ]
    for capteur, (mini, maxi) in PLAGES_CAPTEURS.items():
        regles.append((f"valeur_manquante:{capteur}",
                       gx.expectations.ExpectColumnValuesToNotBeNull(column=capteur)))
        # GE ignore les null dans « between » : ils sont attrapés par la règle précédente
        regles.append((f"hors_plage:{capteur}",
                       gx.expectations.ExpectColumnValuesToBeBetween(
                           column=capteur, min_value=mini, max_value=maxi)))
    return regles


def suite_interventions() -> list[tuple[str, object]]:
    """Règles d'une intervention (CDC de la table interventions)."""
    return [
        ("machine_manquante", gx.expectations.ExpectColumnValuesToNotBeNull(column="machine_id")),
        ("date_debut_manquante", gx.expectations.ExpectColumnValuesToNotBeNull(column="date_debut")),
        ("statut_inconnu", gx.expectations.ExpectColumnValuesToBeInSet(
            column="statut", value_set=STATUTS_INTERVENTION)),
        ("type_inconnu", gx.expectations.ExpectColumnValuesToBeInSet(
            column="type_intervention", value_set=TYPES_INTERVENTION)),
        ("cout_negatif", gx.expectations.ExpectColumnValuesToBeBetween(
            column="cout_total", min_value=0)),
        # Une intervention terminée ne peut pas finir avant d'avoir commencé
        ("duree_negative", gx.expectations.ExpectColumnValuesToBeBetween(
            column="duree_min", min_value=0)),
    ]
