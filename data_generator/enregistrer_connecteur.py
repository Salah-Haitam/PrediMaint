"""
Enregistre (ou met à jour) le connecteur Debezium auprès de Kafka Connect.

PUT /connectors/<nom>/config est idempotent : crée le connecteur s'il n'existe
pas, sinon met à jour sa configuration. La configuration est versionnée dans
ingestion/debezium/maintenance-connector.json et ne contient AUCUN mot de passe
(il est résolu par Kafka Connect depuis son environnement : ${env:...}).
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

CONNECT = os.getenv("CONNECT_URL", "http://kafka-connect:8083")
FICHIER = Path(os.getenv("CONNECTEUR_JSON", "/ingestion/debezium/maintenance-connector.json"))


def requete(methode: str, chemin: str, corps: dict | None = None) -> dict:
    donnees = json.dumps(corps).encode() if corps is not None else None
    req = urllib.request.Request(CONNECT + chemin, data=donnees, method=methode,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as rep:
        contenu = rep.read()
        return json.loads(contenu) if contenu else {}


def main() -> None:
    definition = json.loads(FICHIER.read_text(encoding="utf-8"))
    nom, config = definition["name"], definition["config"]
    requete("PUT", f"/connectors/{nom}/config", config)
    print(f"Connecteur '{nom}' enregistré.")
    # Attente de l'état RUNNING (le snapshot initial démarre tout de suite)
    for _ in range(30):
        try:
            etat = requete("GET", f"/connectors/{nom}/status")
        except urllib.error.HTTPError as e:   # 404 juste après la création : pas encore prêt
            print(f"  statut pas encore disponible (HTTP {e.code})")
            time.sleep(2)
            continue
        taches = [t["state"] for t in etat.get("tasks", [])]
        print(f"  connecteur={etat['connector']['state']} tâches={taches}")
        if etat["connector"]["state"] == "RUNNING" and taches and all(t == "RUNNING" for t in taches):
            return
        time.sleep(2)
    raise SystemExit("Le connecteur n'est pas passé RUNNING : voir make logs S=kafka-connect")


if __name__ == "__main__":
    main()
