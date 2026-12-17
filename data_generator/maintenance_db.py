"""
Règles métier de la base maintenance, PARTAGÉES par :
  - charger_maintenance.py  : chargement initial (référentiels + interventions historiques)
  - service_pannes_live.py  : intervention corrective créée pour chaque panne live

Contient : connexion PostgreSQL, techniciens fictifs, catalogue des pièces,
calcul des coûts d'une intervention. Tout est déterministe (seed).
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import numpy as np
import psycopg

import modele

TAUX_HORAIRE_MAD = 250.0          # coût de la main d'œuvre, dirhams / heure
TECHNICIENS_PAR_SITE = 8

# Catalogue des pièces : (piece_id, libellé, type de panne associé, coût unitaire MAD)
PIECES = [
    ("PC-ROU-01", "Roulement à billes 6205", "roulement", 450.0),
    ("PC-ROU-02", "Kit roulements + graisse", "roulement", 1200.0),
    ("PC-SUR-01", "Ventilateur de refroidissement", "surchauffe", 900.0),
    ("PC-SUR-02", "Sonde de température PT100", "surchauffe", 350.0),
    ("PC-HYD-01", "Joint hydraulique", "fuite_hydraulique", 180.0),
    ("PC-HYD-02", "Flexible haute pression", "fuite_hydraulique", 760.0),
    ("PC-ELE-01", "Contacteur de puissance", "electrique", 520.0),
    ("PC-ELE-02", "Carte de variateur de vitesse", "electrique", 3400.0),
    ("PC-PRV-01", "Kit filtres (préventif)", None, 240.0),
    ("PC-PRV-02", "Huile et graisse (préventif)", None, 150.0),
]

PRENOMS = ["Youssef", "Fatima", "Mohamed", "Khadija", "Omar", "Salma", "Amine", "Imane", "Hamza", "Nadia",
           "Mehdi", "Sara", "Karim", "Laila", "Anas", "Hiba", "Reda", "Meryem", "Yassine", "Zineb"]
NOMS = ["El Amrani", "Benali", "Alaoui", "Bennani", "Tazi", "Idrissi", "Chraibi", "Berrada", "Fassi", "Ouazzani",
        "Kettani", "Lahlou", "Naciri", "Sefrioui", "Bouzidi", "Haddad"]


def connexion() -> psycopg.Connection:
    """Connexion avec le compte applicatif maintenance_app (mot de passe lu dans l'environnement)."""
    return psycopg.connect(
        host=os.getenv("PGHOST", "postgres"), port=int(os.getenv("PGPORT", "5432")),
        dbname="maintenance", user="maintenance_app", password=os.environ["MAINTENANCE_DB_PASSWORD"],
    )


def generer_techniciens(seed: int) -> list[dict]:
    """Techniciens FICTIFS (8 par site). Données personnelles : nom, prénom, email, matricule."""
    rng = np.random.default_rng([seed, 4])
    techniciens, numero = [], 1
    for site in modele.SITES:
        for _ in range(TECHNICIENS_PAR_SITE):
            prenom, nom = str(rng.choice(PRENOMS)), str(rng.choice(NOMS))
            techniciens.append({
                "technicien_id": numero,
                "matricule": f"TEC-{10000 + numero * 37:05d}",
                "nom": nom, "prenom": prenom,
                "email": f"{prenom.lower()}.{nom.lower().replace(' ', '')}{numero}@predimaint.ma",
                "site": site,
            })
            numero += 1
    return techniciens


def techniciens_par_site(techniciens: list[dict]) -> dict[str, list[int]]:
    par_site: dict[str, list[int]] = {}
    for t in techniciens:
        par_site.setdefault(t["site"], []).append(t["technicien_id"])
    return par_site


def intervention_corrective(code: str, machine: modele.Machine, type_panne: str, date_panne: datetime,
                            duree_min: int, par_site: dict[str, list[int]], rng: np.random.Generator,
                            terminee: bool = True) -> dict:
    """Intervention après une panne : un technicien du site, une pièce adaptée à la panne."""
    pieces_possibles = [p for p in PIECES if p[2] == type_panne]
    piece = pieces_possibles[rng.integers(len(pieces_possibles))]
    quantite = int(rng.integers(1, 3))
    return {
        "code_intervention": code,
        "machine_id": machine.machine_id,
        "technicien_id": int(rng.choice(par_site[machine.site])),
        "type_intervention": "corrective",
        "type_panne": type_panne,
        "date_debut": date_panne,
        "date_fin": date_panne + timedelta(minutes=duree_min) if terminee else None,
        "statut": "terminee" if terminee else "en_cours",
        "piece_id": piece[0],
        "quantite_pieces": quantite,
        "cout_main_oeuvre": round(TAUX_HORAIRE_MAD * duree_min / 60, 2),
        "cout_pieces": round(piece[3] * quantite, 2),
    }


def intervention_preventive(code: str, machine: modele.Machine, debut: datetime,
                            par_site: dict[str, list[int]], rng: np.random.Generator) -> dict:
    """Maintenance planifiée : 1 à 2 h, kit préventif, sans panne."""
    duree = int(rng.integers(60, 121))
    piece = PIECES[8 + int(rng.integers(2))]
    return {
        "code_intervention": code,
        "machine_id": machine.machine_id,
        "technicien_id": int(rng.choice(par_site[machine.site])),
        "type_intervention": "preventive",
        "type_panne": None,
        "date_debut": debut,
        "date_fin": debut + timedelta(minutes=duree),
        "statut": "terminee",
        "piece_id": piece[0],
        "quantite_pieces": 1,
        "cout_main_oeuvre": round(TAUX_HORAIRE_MAD * duree / 60, 2),
        "cout_pieces": piece[3],
    }


COLONNES_INTERVENTION = ["code_intervention", "machine_id", "technicien_id", "type_intervention", "type_panne",
                         "date_debut", "date_fin", "statut", "piece_id", "quantite_pieces",
                         "cout_main_oeuvre", "cout_pieces"]

SQL_INSERT_INTERVENTION = (
    f"INSERT INTO interventions ({', '.join(COLONNES_INTERVENTION)}) "
    f"VALUES ({', '.join('%(' + c + ')s' for c in COLONNES_INTERVENTION)}) "
    "ON CONFLICT (code_intervention) DO NOTHING"          # idempotence
)


def techniciens_effaces(cur) -> set[int]:
    """Identifiants des techniciens effacés (droit à l'oubli) : à ne jamais recréer ni réaffecter."""
    try:
        cur.execute("SELECT technicien_id FROM droits_oubli")
        return {r[0] for r in cur.fetchall()}
    except Exception:          # table absente (base pas encore initialisée)
        cur.connection.rollback()
        return set()


def sans_effaces(intervention: dict, effaces: set[int]) -> dict:
    """Une intervention ne pointe jamais vers un technicien effacé (technicien_id -> NULL)."""
    if intervention["technicien_id"] in effaces:
        intervention["technicien_id"] = None
    return intervention
