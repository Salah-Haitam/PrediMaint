"""
Exporteur Prometheus minimal (bibliothèque standard uniquement).

Prometheus « scrape » (lit) toutes les 15 s une page texte /metrics de la forme :
    # HELP predimaint_streaming_lag_offsets Messages Kafka pas encore lus
    # TYPE predimaint_streaming_lag_offsets gauge
    predimaint_streaming_lag_offsets{requete="silver_capteurs",topic="iot.sensors.raw"} 42

Ce module garde la dernière valeur de chaque série en mémoire et sert cette page dans un
thread HTTP. On évite ainsi d'ajouter la bibliothèque prometheus_client aux images.
Le même fichier existe dans data_generator/ (simulateur IoT), qui n'a pas accès à spark_jobs/.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_verrou = threading.Lock()
_valeurs: dict[tuple[str, tuple], float] = {}
_descriptions: dict[str, tuple[str, str]] = {}


def decrire(nom: str, aide: str, type_metrique: str = "gauge") -> None:
    _descriptions[nom] = (aide, type_metrique)


def fixer(nom: str, valeur: float, **labels: str) -> None:
    """Jauge : remplace la valeur de la série (nom, labels)."""
    with _verrou:
        _valeurs[(nom, tuple(sorted(labels.items())))] = float(valeur)


def ajouter(nom: str, increment: float = 1.0, **labels: str) -> None:
    """Compteur : ajoute increment à la série (nom, labels)."""
    cle = (nom, tuple(sorted(labels.items())))
    with _verrou:
        _valeurs[cle] = _valeurs.get(cle, 0.0) + increment


def _texte() -> str:
    lignes, vus = [], set()
    with _verrou:
        series = sorted(_valeurs.items())
    for (nom, labels), valeur in series:
        if nom not in vus:
            vus.add(nom)
            aide, type_metrique = _descriptions.get(nom, ("", "gauge"))
            lignes += [f"# HELP {nom} {aide}", f"# TYPE {nom} {type_metrique}"]
        etiquettes = ",".join(f'{k}="{v}"' for k, v in labels)
        lignes.append(f"{nom}{{{etiquettes}}} {valeur}" if etiquettes else f"{nom} {valeur}")
    return "\n".join(lignes) + "\n"


class _Gestionnaire(BaseHTTPRequestHandler):
    def do_GET(self):  # noqa: N802 (nom imposé par http.server)
        corps = _texte().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(corps)))
        self.end_headers()
        self.wfile.write(corps)

    def log_message(self, *args):   # pas de log pour chaque scrape
        pass


def demarrer_serveur(port: int) -> None:
    """Sert /metrics (toute URL, en fait) sur le port donné, dans un thread démon."""
    serveur = ThreadingHTTPServer(("0.0.0.0", port), _Gestionnaire)
    threading.Thread(target=serveur.serve_forever, daemon=True, name="metriques").start()
