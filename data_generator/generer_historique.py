"""
Génère l'HISTORIQUE capteurs du parc de machines, au format Parquet.

Sorties (dans --sortie, /data par défaut = dossier ./data du dépôt, non versionné) :
  referentiel/machines.parquet       catalogue des machines (pour la base maintenance)
  historique/capteurs/part-*.parquet relevés capteurs (~6,5 M lignes par défaut)
  historique/pannes.parquet          pannes survenues (pour créer les interventions)
  historique/manifest.json           paramètres et statistiques de la génération

Caractéristiques :
  - DÉTERMINISTE : même --seed -> mêmes fichiers (chaque membre du trinôme
    peut régénérer exactement les mêmes données sur sa machine) ;
  - signatures de dégradation 1 à 72 h avant chaque panne (cf. modele.py) ;
  - arrêt de la machine (aucun relevé) pendant la réparation ;
  - anomalies injectées volontairement pour tester Great Expectations en Silver :
    valeurs manquantes, hors plage, doublons, machine inconnue.

Usage (dans le conteneur, via le Makefile) :
  make generate-data                          # paramètres par défaut
  python generer_historique.py --nb-machines 20 --jours 30   # petit jeu de test

Responsable : Haitam SALAH-EDDINE
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

import modele

# Schéma Parquet des relevés : identique au contrat JSON des topics capteurs
SCHEMA_CAPTEURS = pa.schema([
    ("event_id", pa.string()),
    ("machine_id", pa.string()),
    ("event_ts", pa.timestamp("ms", tz="UTC")),
    ("temperature_c", pa.float64()),
    ("vibration_mm_s", pa.float64()),
    ("pression_bar", pa.float64()),
    ("vitesse_tr_min", pa.float64()),
])


def lire_arguments() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Génération de l'historique capteurs (Parquet)")
    p.add_argument("--seed", type=int, default=42, help="graine aléatoire (reproductibilité)")
    p.add_argument("--nb-machines", type=int, default=100)
    p.add_argument("--jours", type=int, default=450, help="profondeur de l'historique")
    p.add_argument("--pas-minutes", type=int, default=10, help="un relevé toutes les N minutes")
    p.add_argument("--fin", default="2026-12-01",
                   help="date de fin (exclue) de l'historique, UTC. Fixe pour la reproductibilité")
    p.add_argument("--taux-anomalies", type=float, default=0.002,
                   help="proportion de lignes rendues invalides (pour Great Expectations)")
    p.add_argument("--machines-par-fichier", type=int, default=10)
    p.add_argument("--sortie", default="/data")
    return p.parse_args()


# ---------------------------------------------------------------------------
# 1. Pannes d'une machine
# ---------------------------------------------------------------------------
def planifier_pannes(machine: modele.Machine, debut_s: float, fin_s: float,
                     rng: np.random.Generator) -> list[dict]:
    """Tire la suite des pannes de la machine sur la période.

    Le temps entre deux pannes suit une loi de Weibull (forme 1,5 : le risque
    augmente avec l'usure) de moyenne = MTBF de la machine. Après chaque panne,
    la machine est arrêtée pendant la réparation, puis repart à neuf.
    """
    forme = 1.5
    # L'âge de la machine est évalué à la fin de l'historique
    mtbf_s = modele.mtbf_jours(machine, datetime.fromtimestamp(fin_s, tz=timezone.utc).date()) * 86400
    echelle = mtbf_s / 0.9027  # 0,9027 = Gamma(1 + 1/1,5) : moyenne de la Weibull = mtbf
    pannes, t = [], debut_s
    while True:
        t_panne = t + rng.weibull(forme) * echelle
        if t_panne >= fin_s:
            return pannes
        duree_arret = modele.tirer_duree_arret_min(machine, rng)
        pannes.append({
            "panne_id": f"P-{machine.machine_id}-{len(pannes) + 1:03d}",
            "machine_id": machine.machine_id,
            "date_panne_s": t_panne,
            "type_panne": modele.tirer_type_panne(machine, rng),
            "duree_arret_min": duree_arret,
            "degradation_h": modele.tirer_duree_degradation_h(rng),
        })
        t = t_panne + duree_arret * 60  # la machine repart après réparation


# ---------------------------------------------------------------------------
# 2. Relevés capteurs d'une machine
# ---------------------------------------------------------------------------
def generer_releves(machine: modele.Machine, pannes: list[dict], debut_s: float, fin_s: float,
                    pas_s: int, rng: np.random.Generator) -> pd.DataFrame:
    # Grille régulière + petite gigue (±30 s) : les capteurs ne sont pas parfaitement synchrones
    epoch_s = np.arange(debut_s, fin_s, pas_s, dtype=np.float64)
    epoch_s = epoch_s + rng.uniform(-30, 30, len(epoch_s))

    m = modele.mesures_nominales(machine, epoch_s, rng)

    garder = np.ones(len(epoch_s), dtype=bool)
    for p in pannes:
        t_panne = p["date_panne_s"]
        debut_degr = t_panne - p["degradation_h"] * 3600
        fenetre = (epoch_s >= debut_degr) & (epoch_s < t_panne)
        if fenetre.any():
            r = modele.avancement(epoch_s[fenetre], debut_degr, t_panne)
            sous = {c: m[c][fenetre] for c in modele.CAPTEURS}
            modele.appliquer_degradation(sous, machine, p["type_panne"], r, rng)
            for c in modele.CAPTEURS:
                m[c][fenetre] = sous[c]
        # Machine arrêtée pendant la réparation : aucun relevé
        garder &= ~((epoch_s >= t_panne) & (epoch_s < t_panne + p["duree_arret_min"] * 60))

    modele.arrondir(m)
    epoch_ms = np.round(epoch_s[garder] * 1000).astype("int64")
    return pd.DataFrame({
        "event_id": [f"{machine.machine_id}-{t}" for t in epoch_ms],
        "machine_id": machine.machine_id,
        "event_ts": pd.to_datetime(epoch_ms, unit="ms", utc=True),
        **{c: m[c][garder] for c in modele.CAPTEURS},
    })


# ---------------------------------------------------------------------------
# 3. Anomalies volontaires (pour la qualité de données en Silver)
# ---------------------------------------------------------------------------
def injecter_anomalies(df: pd.DataFrame, taux: float, rng: np.random.Generator,
                       compteur: dict[str, int]) -> pd.DataFrame:
    """Rend invalide une petite proportion de lignes, répartie en 4 types :
      valeur_manquante : un capteur à null
      hors_plage       : valeur physiquement impossible (999 °C, vitesse négative...)
      doublon          : même relevé envoyé deux fois (même event_id)
      machine_inconnue : machine_id absent du référentiel (M-999)
    """
    n = int(round(len(df) * taux))
    if n == 0:
        return df
    idx = rng.choice(len(df), size=n, replace=False)
    lots = np.array_split(idx, 4)
    df = df.copy()

    for i in lots[0]:  # valeur manquante
        df.iat[i, df.columns.get_loc(str(rng.choice(modele.CAPTEURS)))] = np.nan
    for i in lots[1]:  # hors plage
        capteur, valeur = [("temperature_c", 999.0), ("vibration_mm_s", -1.0),
                           ("pression_bar", -5.0), ("vitesse_tr_min", -100.0)][rng.integers(4)]
        df.iat[i, df.columns.get_loc(capteur)] = valeur
    for i in lots[3]:  # machine inconnue
        df.iat[i, df.columns.get_loc("machine_id")] = "M-999"
        df.iat[i, df.columns.get_loc("event_id")] = "M-999-" + df.iat[i, 0].split("-")[-1]
    doublons = df.iloc[lots[2]]  # doublons : copies exactes, ajoutées en fin
    compteur["valeur_manquante"] += len(lots[0])
    compteur["hors_plage"] += len(lots[1])
    compteur["doublon"] += len(lots[2])
    compteur["machine_inconnue"] += len(lots[3])
    return pd.concat([df, doublons], ignore_index=True)


# ---------------------------------------------------------------------------
# Programme principal
# ---------------------------------------------------------------------------
def main() -> None:
    a = lire_arguments()
    t0 = time.time()
    sortie = Path(a.sortie)
    (sortie / "referentiel").mkdir(parents=True, exist_ok=True)
    dossier_capteurs = sortie / "historique" / "capteurs"
    dossier_capteurs.mkdir(parents=True, exist_ok=True)
    for ancien in dossier_capteurs.glob("part-*.parquet"):  # régénération propre
        ancien.unlink()

    fin = datetime.fromisoformat(a.fin).replace(tzinfo=timezone.utc)
    debut = fin - timedelta(days=a.jours)
    debut_s, fin_s = debut.timestamp(), fin.timestamp()
    print(f"Période : {debut:%Y-%m-%d} -> {fin:%Y-%m-%d} ({a.jours} j), "
          f"{a.nb_machines} machines, un relevé / {a.pas_minutes} min, seed={a.seed}")

    # --- Référentiel machines ---
    machines = modele.generer_catalogue(a.nb_machines, a.seed)
    pd.DataFrame([{
        "machine_id": m.machine_id, "type_machine": m.type_machine, "site": m.site,
        "ligne": m.ligne, "date_mise_en_service": m.date_mise_en_service,
    } for m in machines]).to_parquet(sortie / "referentiel" / "machines.parquet", index=False)

    # --- Relevés + pannes, par paquets de machines (mémoire limitée) ---
    toutes_pannes: list[dict] = []
    anomalies = {"valeur_manquante": 0, "hors_plage": 0, "doublon": 0, "machine_inconnue": 0}
    nb_lignes = nb_positifs = 0
    for num_fichier, i0 in enumerate(range(0, len(machines), a.machines_par_fichier)):
        morceaux = []
        for idx in range(i0, min(i0 + a.machines_par_fichier, len(machines))):
            machine = machines[idx]
            rng = np.random.default_rng([a.seed, 1, idx])  # flux aléatoire propre à la machine
            pannes = planifier_pannes(machine, debut_s, fin_s, rng)
            releves = generer_releves(machine, pannes, debut_s, fin_s, a.pas_minutes * 60, rng)
            # Statistique : part des relevés situés dans les 24 h avant une panne (= label positif)
            t = (releves["event_ts"] - pd.Timestamp(0, tz="UTC")).dt.total_seconds().to_numpy()
            for p in pannes:
                nb_positifs += int(((t >= p["date_panne_s"] - 86400) & (t < p["date_panne_s"])).sum())
            toutes_pannes += pannes
            morceaux.append(releves)

        lot = pd.concat(morceaux, ignore_index=True)
        lot = injecter_anomalies(lot, a.taux_anomalies, np.random.default_rng([a.seed, 3, num_fichier]), anomalies)
        lot = lot.sort_values(["machine_id", "event_ts"], kind="stable")
        table = pa.Table.from_pandas(lot, schema=SCHEMA_CAPTEURS, preserve_index=False)
        pq.write_table(table, dossier_capteurs / f"part-{num_fichier:04d}.parquet", compression="snappy")
        nb_lignes += len(lot)
        print(f"  part-{num_fichier:04d}.parquet : {len(lot):>9,} lignes".replace(",", " "))

    # --- Pannes (contrat pour le chargement des interventions dans la base maintenance) ---
    # columns=... : le fichier garde le bon schéma même s'il n'y a aucune panne (petit jeu de test)
    df_pannes = pd.DataFrame(toutes_pannes, columns=["panne_id", "machine_id", "date_panne_s", "type_panne",
                                                     "duree_arret_min", "degradation_h"])
    df_pannes["date_panne"] = pd.to_datetime(np.round(df_pannes["date_panne_s"] * 1000).astype("int64"),
                                             unit="ms", utc=True)
    df_pannes = df_pannes[["panne_id", "machine_id", "date_panne", "type_panne", "duree_arret_min"]]
    df_pannes.sort_values(["date_panne", "machine_id"]).to_parquet(
        sortie / "historique" / "pannes.parquet", index=False)

    # --- Manifeste : paramètres + statistiques (pour vérifier la reproductibilité) ---
    manifest = {
        "genere_le": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "parametres": vars(a),
        "periode": {"debut": debut.isoformat(), "fin": fin.isoformat()},
        "nb_machines": len(machines),
        "nb_releves": nb_lignes,
        "nb_pannes": len(df_pannes),
        "pannes_par_type": df_pannes["type_panne"].value_counts().to_dict(),
        "anomalies_injectees": anomalies,
        "taux_positifs_24h": round(nb_positifs / nb_lignes, 4),
    }
    (sortie / "historique" / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False))

    print(f"Relevés : {nb_lignes:,} | pannes : {len(df_pannes)} | "
          f"positifs (panne < 24 h) : {manifest['taux_positifs_24h']:.2%}".replace(",", " "))
    print(f"Anomalies injectées : {anomalies}")
    print(f"Terminé en {time.time() - t0:.0f} s -> {sortie}")


if __name__ == "__main__":
    main()
