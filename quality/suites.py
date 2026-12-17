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


# Historique des versions de la logique (LOGIC_VERSION, rejeu Kappa) :
#   v1 : un relevé avec un capteur manquant (null) part en quarantaine.
#   v2 : changement de règle métier : un relevé avec UN SEUL capteur muet est conservé
#        (le capteur reste à null, les autres mesures sont exploitables) ; à partir de
#        2 capteurs manquants, il part en quarantaine ("capteurs_manquants").
#        Effet visible après rejeu : ~3 230 relevés de plus en Silver et en Gold.
MAX_CAPTEURS_MANQUANTS_V2 = 1


def suite_capteurs(machines_connues: list[str], version: int = 1) -> list[tuple[str, object]]:
    """Règles d'un relevé capteur. machines_connues = référentiel lu dans le CDC."""
    regles: list[tuple[str, object]] = [
        ("event_ts_manquant", gx.expectations.ExpectColumnValuesToNotBeNull(column="event_ts")),
        ("machine_inconnue", gx.expectations.ExpectColumnValuesToBeInSet(
            column="machine_id", value_set=machines_connues)),
    ]
    if version >= 2:
        regles.append(("capteurs_manquants", gx.expectations.ExpectColumnValuesToBeBetween(
            column="nb_capteurs_manquants", min_value=0, max_value=MAX_CAPTEURS_MANQUANTS_V2)))
    for capteur, (mini, maxi) in PLAGES_CAPTEURS.items():
        if version < 2:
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


# ---------------------------------------------------------------------------------------
# Contrôles BATCH (Phase 5) : première tâche du DAG Airflow, avant le cube et le ML.
# Ici on ne rejette pas des lignes : on vérifie qu'une TABLE entière est saine ; si une
# règle échoue, la tâche échoue et la suite du DAG (cube, features, modèle) ne tourne pas.
# ---------------------------------------------------------------------------------------
TAUX_QUARANTAINE_MAX = 0.01   # au-delà de 1 % de rejets, la source a un problème
FRAICHEUR_MAX_H = 6           # l'application streaming a écrit en Silver il y a moins de 6 h


def suite_lot_silver_capteurs() -> list[tuple[str, object]]:
    """Silver capteurs (derniers jours) : clé unique, colonnes obligatoires, table non vide."""
    return [
        ("table_vide", gx.expectations.ExpectTableRowCountToBeBetween(min_value=1)),
        ("doublon_event_id", gx.expectations.ExpectColumnValuesToBeUnique(column="event_id")),
        ("machine_manquante", gx.expectations.ExpectColumnValuesToNotBeNull(column="machine_id")),
        ("event_ts_manquant", gx.expectations.ExpectColumnValuesToNotBeNull(column="event_ts")),
    ]


def suite_lot_gold_mesures() -> list[tuple[str, object]]:
    """Gold mesures_horaires : au moins un relevé par heure agrégée, moyennes plausibles."""
    regles: list[tuple[str, object]] = [
        ("heure_sans_releve", gx.expectations.ExpectColumnValuesToBeBetween(column="nb_releves", min_value=1)),
    ]
    for capteur, (mini, maxi) in PLAGES_CAPTEURS.items():
        regles.append((f"moyenne_hors_plage:{capteur}", gx.expectations.ExpectColumnValuesToBeBetween(
            column=f"{capteur}_moyenne", min_value=mini, max_value=maxi)))
    return regles


def suite_lot_indicateurs() -> list[tuple[str, object]]:
    """Indicateurs globaux (une ligne) : taux de quarantaine et fraîcheur de Silver."""
    return [
        ("taux_quarantaine_trop_haut", gx.expectations.ExpectColumnValuesToBeBetween(
            column="taux_quarantaine", min_value=0, max_value=TAUX_QUARANTAINE_MAX)),
        ("silver_pas_frais", gx.expectations.ExpectColumnValuesToBeBetween(
            column="heures_depuis_derniere_ecriture", min_value=0, max_value=FRAICHEUR_MAX_H)),
    ]
