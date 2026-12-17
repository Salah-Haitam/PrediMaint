"""
Chargement initial de la base métier "maintenance" (source du CDC Debezium).

  1. crée le schéma (schema_maintenance.sql) et la publication Debezium ;
  2. charge les machines depuis data/referentiel/machines.parquet ;
  3. crée les techniciens fictifs et le catalogue des pièces ;
  4. crée une intervention CORRECTIVE par panne de data/historique/pannes.parquet
     et des interventions PRÉVENTIVES (environ tous les 30 jours par machine).

Idempotent : relancer le script ne crée aucun doublon (ON CONFLICT DO NOTHING).
Prérequis : make generate-history (fichiers Parquet présents dans /data).
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

import maintenance_db as mdb
import modele


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--donnees", default="/data")
    a = p.parse_args()
    donnees = Path(a.donnees)

    machines_df = pd.read_parquet(donnees / "referentiel" / "machines.parquet")
    pannes = pd.read_parquet(donnees / "historique" / "pannes.parquet")
    manifest = json.loads((donnees / "historique" / "manifest.json").read_text())
    debut = datetime.fromisoformat(manifest["periode"]["debut"])
    fin = datetime.fromisoformat(manifest["periode"]["fin"])

    # Machines du catalogue (objets modele.Machine, même seed que le générateur)
    machines = {m.machine_id: m for m in modele.generer_catalogue(len(machines_df), a.seed)}
    techniciens = mdb.generer_techniciens(a.seed)
    par_site = mdb.techniciens_par_site(techniciens)
    rng = np.random.default_rng([a.seed, 5])

    with mdb.connexion() as cnx, cnx.cursor() as cur:
        # --- 1. Schéma ---------------------------------------------------------
        cur.execute((Path(__file__).parent / "schema_maintenance.sql").read_text(encoding="utf-8"))

        # --- 2. Machines ---------------------------------------------------------
        cur.executemany(
            "INSERT INTO machines (machine_id, type_machine, site, ligne, date_mise_en_service) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (machine_id) DO NOTHING",
            [(r.machine_id, r.type_machine, r.site, r.ligne, r.date_mise_en_service)
             for r in machines_df.itertuples()])

        # --- 3. Techniciens et pièces ------------------------------------------------
        # Droit à l'oubli : un technicien effacé n'est jamais recréé (registre droits_oubli)
        effaces = mdb.techniciens_effaces(cur)
        techniciens_a_charger = [t for t in techniciens if t["technicien_id"] not in effaces]
        cur.executemany(
            "INSERT INTO techniciens (technicien_id, matricule, nom, prenom, email, site) "
            "VALUES (%(technicien_id)s, %(matricule)s, %(nom)s, %(prenom)s, %(email)s, %(site)s) "
            "ON CONFLICT (technicien_id) DO NOTHING", techniciens_a_charger)
        cur.executemany(
            "INSERT INTO pieces (piece_id, libelle, type_panne, cout_unitaire) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (piece_id) DO NOTHING", mdb.PIECES)

        # --- 4a. Interventions correctives (une par panne historique) ----------------
        correctives = [
            mdb.intervention_corrective(
                r.panne_id, machines[r.machine_id], r.type_panne,
                r.date_panne.to_pydatetime(), int(r.duree_arret_min), par_site, rng)
            for r in pannes.itertuples()
        ]
        # --- 4b. Interventions préventives (tous les 30 ± 5 jours par machine) -------
        preventives = []
        for machine in machines.values():
            t, n = debut + timedelta(days=float(rng.uniform(0, 30))), 1
            while t < fin:
                debut_prev = t.replace(hour=int(rng.integers(6, 10)), minute=0, second=0, microsecond=0)
                preventives.append(mdb.intervention_preventive(
                    f"PV-{machine.machine_id}-{n:03d}", machine, debut_prev, par_site, rng))
                t += timedelta(days=float(rng.uniform(25, 35)))
                n += 1

        cur.executemany(mdb.SQL_INSERT_INTERVENTION,
                        [mdb.sans_effaces(i, effaces) for i in correctives + preventives])

        cur.execute("SELECT type_intervention, count(*) FROM interventions GROUP BY 1 ORDER BY 1")
        bilan = dict(cur.fetchall())
    print(f"Base maintenance chargée : {len(machines_df)} machines, {len(techniciens_a_charger)} techniciens "
          f"({len(effaces)} effacé(s) au titre du droit à l'oubli), "
          f"{len(mdb.PIECES)} pièces, interventions = {bilan}")
    print(f"(chargement à {datetime.now(timezone.utc):%H:%M:%S} UTC, idempotent)")


if __name__ == "__main__":
    main()
