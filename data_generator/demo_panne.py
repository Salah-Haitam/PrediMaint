"""
MODE DÉMONSTRATION : force une panne progressive sur une machine du simulateur IoT.

    make demo-panne M=M-042 [TYPE=roulement] [DUREE=600]
    (= docker compose exec iot-simulator python demo_panne.py M-042 --type roulement --duree-s 600)

Le script dépose une commande JSON dans /tmp/commandes/ du conteneur du simulateur.
À son tick suivant (≤ 5 s), le simulateur la lit, la supprime et fait entrer la machine
en DÉGRADATION : même signature physique que l'historique (modele.appliquer_degradation,
montée quadratique), mais sur DUREE secondes au lieu de 24 à 72 h. À la fin, la machine
tombe en panne (intervention corrective créée par intervention-writer), puis repart.

Ce mode existe uniquement pour rendre la prédiction visible pendant la soutenance.
Il ne touche ni l'historique ni les données d'entraînement.

Responsable : Haitam SALAH-EDDINE (avec assistant)
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import modele

DOSSIER = "/tmp/commandes"
TYPES_PANNE = ["roulement", "surchauffe", "fuite_hydraulique", "electrique"]


def lire_commandes(dossier: Path) -> list[dict]:
    """Commandes en attente (lues puis supprimées). Appelé à chaque tick par le simulateur."""
    commandes = []
    if not dossier.is_dir():
        return commandes
    for f in sorted(dossier.glob("*.json")):
        try:
            commandes.append(json.loads(f.read_text(encoding="utf-8")))
        except (OSError, ValueError) as err:
            print(f"[DÉMO] commande illisible {f.name} : {err}", flush=True)
        f.unlink(missing_ok=True)
    return commandes


def main() -> None:
    p = argparse.ArgumentParser(description="Mode démonstration : panne progressive forcée sur une machine")
    p.add_argument("machine_id", help="ex. M-042")
    p.add_argument("--type", dest="type_panne", default="roulement", choices=TYPES_PANNE)
    p.add_argument("--duree-s", type=float, default=600.0,
                   help="durée de la dégradation avant la panne (défaut 600 s = 10 min)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--nb-machines", type=int, default=100)
    a = p.parse_args()

    connues = {m.machine_id for m in modele.generer_catalogue(a.nb_machines, a.seed)}
    if a.machine_id not in connues:
        raise SystemExit(f"Machine inconnue : {a.machine_id} (parc : M-001 à M-{a.nb_machines:03d})")
    if a.duree_s < 60:
        raise SystemExit("--duree-s doit valoir au moins 60 s")

    dossier = Path(DOSSIER)
    dossier.mkdir(parents=True, exist_ok=True)
    commande = {"machine_id": a.machine_id, "type_panne": a.type_panne, "duree_s": a.duree_s,
                "demande_ts": time.time()}
    # écriture atomique : fichier temporaire puis renommage (le simulateur ne lit jamais un fichier à moitié écrit)
    tmp = dossier / f".{a.machine_id}.tmp"
    tmp.write_text(json.dumps(commande), encoding="utf-8")
    tmp.rename(dossier / f"{a.machine_id}-{int(commande['demande_ts'])}.json")
    print(f"[DÉMO] commande envoyée : {a.machine_id}, dégradation « {a.type_panne} » sur {a.duree_s:.0f} s "
          f"puis panne (prise en compte au prochain tick du simulateur, ≤ 5 s)")


if __name__ == "__main__":
    main()
