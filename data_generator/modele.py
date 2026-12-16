"""
Modèle physique simplifié des machines, PARTAGÉ par :
  - generer_historique.py : historique capteurs (Parquet) + pannes.parquet
  - simulateur_iot.py     : flux temps réel vers Kafka

Les deux utilisent exactement les mêmes profils et les mêmes signatures de
dégradation : les données historiques et live sont donc cohérentes, et un
modèle entraîné sur l'historique reste valable sur le flux live.

Responsable : Haitam SALAH-EDDINE
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone

import numpy as np

# ---------------------------------------------------------------------------
# Format des messages (contrat de données, cf. docs/contrats_donnees.md)
# ---------------------------------------------------------------------------
SCHEMA_VERSION = 1
CAPTEURS = ["temperature_c", "vibration_mm_s", "pression_bar", "vitesse_tr_min"]
ARRONDIS = {"temperature_c": 2, "vibration_mm_s": 3, "pression_bar": 2, "vitesse_tr_min": 1}

# ---------------------------------------------------------------------------
# Profils nominaux par type de machine
#   valeur nominale de chaque capteur, MTBF moyen (jours) et durée médiane
#   d'arrêt après une panne (minutes).
# ---------------------------------------------------------------------------
PROFILS = {
    "presse":      {"temperature_c": 65.0, "vibration_mm_s": 2.8, "pression_bar": 180.0,
                    "vitesse_tr_min": 900.0,  "mtbf_jours": 40, "arret_median_min": 240},
    "compresseur": {"temperature_c": 80.0, "vibration_mm_s": 3.5, "pression_bar": 8.0,
                    "vitesse_tr_min": 2950.0, "mtbf_jours": 35, "arret_median_min": 180},
    "pompe":       {"temperature_c": 55.0, "vibration_mm_s": 2.0, "pression_bar": 6.0,
                    "vitesse_tr_min": 1450.0, "mtbf_jours": 45, "arret_median_min": 120},
    "convoyeur":   {"temperature_c": 45.0, "vibration_mm_s": 1.5, "pression_bar": 2.0,
                    "vitesse_tr_min": 300.0,  "mtbf_jours": 55, "arret_median_min": 90},
}
# Répartition du parc par type
POIDS_TYPES = {"presse": 0.25, "compresseur": 0.25, "pompe": 0.30, "convoyeur": 0.20}

# Probabilité de chaque type de panne selon le type de machine
PROBA_PANNES = {
    "presse":      {"fuite_hydraulique": 0.40, "surchauffe": 0.20, "roulement": 0.20, "electrique": 0.20},
    "compresseur": {"surchauffe": 0.40, "roulement": 0.30, "electrique": 0.20, "fuite_hydraulique": 0.10},
    "pompe":       {"roulement": 0.35, "fuite_hydraulique": 0.35, "surchauffe": 0.15, "electrique": 0.15},
    "convoyeur":   {"roulement": 0.50, "electrique": 0.30, "surchauffe": 0.20},
}

SITES = ["CASABLANCA", "TANGER", "KENITRA"]
LIGNES_PAR_SITE = 3

# Bruit de mesure (écart-type) : absolu pour la température, relatif pour le reste
BRUIT_TEMPERATURE = 1.2
BRUIT_RELATIF = {"vibration_mm_s": 0.08, "pression_bar": 0.02, "vitesse_tr_min": 0.01}

# Durée de la signature de dégradation avant une panne
PROBA_PANNE_SOUDAINE = 0.15          # 15 % des pannes préviennent très peu
DEGRADATION_H = (24.0, 72.0)         # panne "normale" : 24 à 72 h de signes avant-coureurs
DEGRADATION_SOUDAINE_H = (1.0, 6.0)  # panne "soudaine" : 1 à 6 h seulement


@dataclass(frozen=True)
class Machine:
    """Une machine du parc (référentiel partagé avec la base maintenance)."""
    machine_id: str
    type_machine: str
    site: str
    ligne: str
    date_mise_en_service: date

    def age_annees(self, a_la_date: date) -> float:
        return (a_la_date - self.date_mise_en_service).days / 365.25


def generer_catalogue(nb_machines: int, seed: int) -> list[Machine]:
    """Crée le parc de machines, de façon DÉTERMINISTE (même seed -> même parc).

    Le générateur d'historique et le simulateur appellent cette fonction avec
    la même seed : ils voient donc exactement les mêmes machines.
    """
    rng = np.random.default_rng([seed, 0])   # flux aléatoire dédié au catalogue
    types = list(POIDS_TYPES)
    machines = []
    for i in range(nb_machines):
        site = SITES[i % len(SITES)]
        ligne = f"{site[:3]}-L{rng.integers(1, LIGNES_PAR_SITE + 1)}"
        type_machine = str(rng.choice(types, p=list(POIDS_TYPES.values())))
        mise_en_service = date(int(rng.integers(2012, 2025)), int(rng.integers(1, 13)), 1)
        machines.append(Machine(f"M-{i + 1:03d}", type_machine, site, ligne, mise_en_service))
    return machines


def mtbf_jours(machine: Machine, a_la_date: date) -> float:
    """MTBF moyen de la machine : les machines anciennes tombent plus souvent en panne."""
    return PROFILS[machine.type_machine]["mtbf_jours"] / (1.0 + 0.04 * machine.age_annees(a_la_date))


def tirer_type_panne(machine: Machine, rng: np.random.Generator) -> str:
    probas = PROBA_PANNES[machine.type_machine]
    return str(rng.choice(list(probas), p=list(probas.values())))


def tirer_duree_degradation_h(rng: np.random.Generator) -> float:
    """Durée (heures) pendant laquelle la panne se prépare (signature visible)."""
    if rng.random() < PROBA_PANNE_SOUDAINE:
        return float(rng.uniform(*DEGRADATION_SOUDAINE_H))
    return float(rng.uniform(*DEGRADATION_H))


def tirer_duree_arret_min(machine: Machine, rng: np.random.Generator) -> int:
    """Durée de l'arrêt après la panne (réparation), loi log-normale."""
    mediane = PROFILS[machine.type_machine]["arret_median_min"]
    return int(max(15, round(mediane * rng.lognormal(0.0, 0.5))))


def mesures_nominales(machine: Machine, epoch_s: np.ndarray, rng: np.random.Generator) -> dict[str, np.ndarray]:
    """Valeurs capteurs d'une machine en BON état, aux instants epoch_s (secondes UTC).

    = valeur nominale + cycle jour/nuit (charge de production) + bruit de mesure.
    """
    profil = PROFILS[machine.type_machine]
    n = len(epoch_s)
    # Cycle journalier : charge plus forte en journée (pic vers 14 h UTC)
    cycle = np.sin(2 * np.pi * ((epoch_s / 3600.0) % 24 - 8) / 24)
    m = {
        "temperature_c": profil["temperature_c"] + 2.0 * cycle + rng.normal(0, BRUIT_TEMPERATURE, n),
        "vibration_mm_s": profil["vibration_mm_s"] * (1 + rng.normal(0, BRUIT_RELATIF["vibration_mm_s"], n)),
        "pression_bar": profil["pression_bar"] * (1 + rng.normal(0, BRUIT_RELATIF["pression_bar"], n)),
        "vitesse_tr_min": profil["vitesse_tr_min"] * (1 + 0.01 * cycle
                                                      + rng.normal(0, BRUIT_RELATIF["vitesse_tr_min"], n)),
    }
    m["vibration_mm_s"] = np.abs(m["vibration_mm_s"])
    return m


def appliquer_degradation(m: dict[str, np.ndarray], machine: Machine, type_panne: str,
                          r: np.ndarray, rng: np.random.Generator) -> None:
    """Ajoute la SIGNATURE de dégradation (modifie m sur place).

    r : avancement de la dégradation, entre 0 (début) et 1 (instant de la panne).
    Chaque type de panne a un capteur principal très touché et des capteurs
    secondaires légèrement touchés (le modèle ML ne doit pas être trivial).
    """
    profil = PROFILS[machine.type_machine]
    if type_panne == "surchauffe":
        m["temperature_c"] += 25.0 * r
        m["vibration_mm_s"] *= 1 + 0.3 * r
    elif type_panne == "roulement":
        m["vibration_mm_s"] *= 1 + 2.5 * r + np.abs(rng.normal(0, 0.5, len(r))) * r  # pics de vibration
        m["temperature_c"] += 6.0 * r
    elif type_panne == "fuite_hydraulique":
        m["pression_bar"] *= 1 - 0.35 * r
        m["vitesse_tr_min"] *= 1 - 0.04 * r
        m["temperature_c"] += 3.0 * r
    elif type_panne == "electrique":
        m["vitesse_tr_min"] += rng.normal(0, profil["vitesse_tr_min"] * 0.06, len(r)) * r  # vitesse instable
        m["temperature_c"] += 5.0 * r
        m["vibration_mm_s"] *= 1 + 0.4 * r
    else:
        raise ValueError(f"Type de panne inconnu : {type_panne}")


def avancement(epoch_s: np.ndarray, debut_s: float, fin_s: float) -> np.ndarray:
    """Avancement r de la dégradation : 0 avant debut_s, croissance quadratique
    (lente puis rapide) jusqu'à 1 à fin_s (instant de la panne)."""
    r = np.clip((epoch_s - debut_s) / max(fin_s - debut_s, 1.0), 0.0, 1.0)
    return r ** 2


def arrondir(m: dict[str, np.ndarray]) -> None:
    for c, d in ARRONDIS.items():
        m[c] = np.round(m[c], d)


def iso_utc(epoch_ms: int) -> str:
    """Horodatage ISO 8601 UTC en millisecondes, ex. 2026-12-01T10:20:30.123Z."""
    return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
