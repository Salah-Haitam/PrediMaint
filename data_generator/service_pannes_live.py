"""
Service "pannes live" : transforme chaque panne du simulateur en INTERVENTION
CORRECTIVE dans PostgreSQL, pour qu'elle passe en direct par le CDC Debezium.

  data/live/pannes_live.jsonl  --(lecture continue)-->  INSERT interventions (statut en_cours)
                                                    --(fin de réparation)-->  UPDATE statut terminee

Dans Kafka (topic maintenance.public.interventions) on voit donc, pour une
panne live, un événement "c" (création) puis un événement "u" (mise à jour).

Idempotent : le code de l'intervention est le panne_id (PL-...). Si le service
redémarre et relit tout le fichier, ON CONFLICT DO NOTHING évite les doublons.
Voir docs/contrats_donnees.md §4.
"""
from __future__ import annotations

import json
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

import maintenance_db as mdb
import modele

FICHIER = Path(os.getenv("FICHIER_PANNES_LIVE", "/data/live/pannes_live.jsonl"))
SEED = int(os.getenv("SEED", "42"))
NB_MACHINES = int(os.getenv("NB_MACHINES", "100"))
HEARTBEAT = Path("/tmp/heartbeat")


def main() -> None:
    machines = {m.machine_id: m for m in modele.generer_catalogue(NB_MACHINES, SEED)}
    par_site = mdb.techniciens_par_site(mdb.generer_techniciens(SEED))
    rng = np.random.default_rng()          # pas besoin de reproductibilité pour le live
    position = 0                           # octets déjà lus dans le fichier
    a_terminer: dict[str, datetime] = {}   # code_intervention -> heure de fin prévue
    arret = False

    def stop(*_):
        nonlocal arret
        arret = True
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    print(f"Service pannes live : lecture de {FICHIER}", flush=True)
    with mdb.connexion() as cnx:
        cnx.autocommit = True
        while not arret:
            # --- 1. Nouvelles lignes du fichier (lecture façon "tail -f") ---------
            if FICHIER.exists():
                with FICHIER.open("r", encoding="utf-8") as f:
                    f.seek(position)
                    for ligne in f:
                        if not ligne.endswith("\n"):      # ligne en cours d'écriture : on attend
                            break
                        position += len(ligne.encode("utf-8"))
                        panne = json.loads(ligne)
                        machine = machines.get(panne["machine_id"])
                        if machine is None:
                            continue
                        date_panne = datetime.fromisoformat(panne["date_panne"].replace("Z", "+00:00"))
                        interv = mdb.intervention_corrective(
                            panne["panne_id"], machine, panne["type_panne"], date_panne,
                            int(panne["duree_arret_min"]), par_site, rng, terminee=False)
                        with cnx.cursor() as cur:
                            # Droit à l'oubli : jamais de technicien effacé (registre relu à chaque panne)
                            mdb.sans_effaces(interv, mdb.techniciens_effaces(cur))
                            cur.execute(mdb.SQL_INSERT_INTERVENTION, interv)
                            if cur.rowcount:
                                print(f"[INSERT] {panne['panne_id']} ({panne['type_panne']}) -> en_cours", flush=True)
                        fin = date_panne.timestamp() + int(panne["duree_arret_min"]) * 60
                        a_terminer[panne["panne_id"]] = datetime.fromtimestamp(fin, tz=timezone.utc)

            # --- 2. Réparations terminées : UPDATE (événement "u" dans le CDC) ----
            maintenant = datetime.now(timezone.utc)
            for code, fin in list(a_terminer.items()):
                if fin <= maintenant:
                    with cnx.cursor() as cur:
                        cur.execute(
                            "UPDATE interventions SET statut = 'terminee', date_fin = %s, updated_at = now() "
                            "WHERE code_intervention = %s AND statut = 'en_cours'", (fin, code))
                        if cur.rowcount:
                            print(f"[UPDATE] {code} -> terminee", flush=True)
                    del a_terminer[code]

            HEARTBEAT.touch()
            time.sleep(2)


if __name__ == "__main__":
    main()
