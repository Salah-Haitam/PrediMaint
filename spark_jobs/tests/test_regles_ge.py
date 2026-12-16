"""
Test unitaire des règles Great Expectations et de la pseudonymisation, sur un petit
jeu de données construit à la main (sans attendre le streaming).

Lancement : make test-silver      Code retour 1 si un contrôle échoue.
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
import sys

from common import config
from quality import suites
from silver import pseudonymisation, validation

spark = config.session("test-regles-ge")
machines = [f"M-{i:03d}" for i in range(1, 101)]

releves = spark.createDataFrame([
    ("M-001-1", "M-001", "2026-01-01T00:00:00.000Z", 50.0, 2.0, 6.0, 1400.0),   # valide
    ("M-999-2", "M-999", "2026-01-01T00:00:00.000Z", 50.0, 2.0, 6.0, 1400.0),   # machine inconnue
    ("M-002-3", "M-002", "2026-01-01T00:00:00.000Z", 999.0, None, 6.0, 1400.0),  # 2 défauts
    ("M-003-4", "M-003", None, 50.0, 2.0, -5.0, 1400.0),                         # 2 défauts
], "event_id string, machine_id string, event_ts string, temperature_c double, "
   "vibration_mm_s double, pression_bar double, vitesse_tr_min double")

valides, rejetes, _ = validation.valider(releves, suites.suite_capteurs(machines), "event_id", "capteurs")
obtenu = {r["event_id"]: r["raison_rejet"] for r in rejetes.collect()}
attendu = {
    "M-999-2": "machine_inconnue",
    "M-002-3": "hors_plage:temperature_c;valeur_manquante:vibration_mm_s",
    "M-003-4": "event_ts_manquant;hors_plage:pression_bar",
}
echecs = []
if [r["event_id"] for r in valides.collect()] != ["M-001-1"]:
    echecs.append("lignes valides")
if obtenu != attendu:
    echecs.append(f"raisons de rejet : {obtenu}")

# Pseudonymisation : hash stable, colonnes personnelles supprimées
tech = spark.createDataFrame([(1, "TEC-10001", "Alaoui", "Sara", "s.alaoui@x.ma", "TANGER")],
                             "technicien_id int, matricule string, nom string, prenom string, email string, site string")
p = pseudonymisation.pseudonymiser_techniciens(tech)
ligne = p.collect()[0]
if set(p.columns) != {"technicien_id", "site", "matricule_hash"} or len(ligne["matricule_hash"]) != 64:
    echecs.append(f"pseudonymisation : {p.columns}")
if ligne["matricule_hash"] != pseudonymisation.pseudonymiser_techniciens(tech).collect()[0]["matricule_hash"]:
    echecs.append("hash non déterministe")

spark.stop()
print("RÉSULTAT :", "OK" if not echecs else f"ÉCHEC {echecs}")
sys.exit(1 if echecs else 0)
