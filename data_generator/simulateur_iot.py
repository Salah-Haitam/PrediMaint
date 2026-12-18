"""
Simulateur IoT TEMPS RÉEL : envoie les relevés capteurs du parc dans Kafka.

  topic  : iot.sensors.raw (par défaut)
  clé    : machine_id  -> tous les relevés d'une machine vont dans la même
           partition, donc restent dans l'ordre chronologique
  valeur : JSON identique à celui de l'historique (cf. docs/contrats_donnees.md)

Fonctionnement : toutes les --intervalle-s secondes, chaque machine en marche
envoie un relevé horodaté à l'instant présent. De temps en temps, une machine
entre en DÉGRADATION (mêmes signatures que l'historique, modele.py), tombe en
PANNE, s'arrête le temps de la réparation, puis repart. Les durées sont
raccourcies (minutes au lieu d'heures) pour être visibles pendant une démo.

Les pannes live sont écrites dans /data/live/pannes_live.jsonl (même champs
que pannes.parquet) ; le service intervention-writer en fait des interventions.

MODE DÉMONSTRATION (make demo-panne M=M-042) : demo_panne.py dépose une commande
dans /tmp/commandes/ ; à chaque tick, le simulateur la lit et force une
dégradation PROGRESSIVE sur la machine demandée (même signature que l'historique,
mais sur quelques minutes au lieu de 24 à 72 h), puis la panne. Ce mode ne sert
qu'à la soutenance : il n'existe pas dans les données d'entraînement.

Responsable : Haitam SALAH-EDDINE
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from confluent_kafka import Producer

import demo_panne
import metriques
import modele

PORT_METRIQUES = 8000   # page /metrics lue par Prometheus (Phase 6)
PHASES = {"marche": 0, "degradation": 1, "arret": 2}


def lire_arguments() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Simulateur IoT temps réel -> Kafka")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    p.add_argument("--topic", default=os.getenv("TOPIC_CAPTEURS", "iot.sensors.raw"))
    p.add_argument("--seed", type=int, default=42, help="même seed que l'historique -> même parc")
    p.add_argument("--nb-machines", type=int, default=100)
    p.add_argument("--intervalle-s", type=float, default=5.0, help="un relevé par machine toutes les N s")
    p.add_argument("--pannes-par-heure", type=float, default=6.0, help="nombre moyen de pannes (tout le parc)")
    p.add_argument("--duree-degradation-s", type=float, default=300.0, help="durée de la signature avant panne")
    p.add_argument("--duree-arret-s", type=float, default=120.0, help="durée de la réparation")
    p.add_argument("--taux-anomalies", type=float, default=0.002)
    p.add_argument("--sortie-pannes", default="/data/live/pannes_live.jsonl")
    p.add_argument("--commandes", default=demo_panne.DOSSIER, help="dossier des commandes de démonstration")
    return p.parse_args()


@dataclass
class Etat:
    """État courant d'une machine dans la simulation."""
    phase: str = "marche"          # marche | degradation | arret
    type_panne: str | None = None
    debut_degradation: float = 0.0
    fin_degradation: float = 0.0
    fin_arret: float = 0.0
    nb_pannes: int = 0
    demo: bool = False             # dégradation forcée par une commande de démonstration


def construire_message(machine: modele.Machine, etat: Etat, maintenant: float,
                       rng: np.random.Generator) -> dict:
    """Un relevé capteur, avec la dégradation éventuelle en cours."""
    t = np.array([maintenant])
    m = modele.mesures_nominales(machine, t, rng)
    if etat.phase == "degradation":
        r = modele.avancement(t, etat.debut_degradation, etat.fin_degradation)
        modele.appliquer_degradation(m, machine, etat.type_panne, r, rng)
    modele.arrondir(m)
    ts_ms = int(maintenant * 1000)
    return {
        "schema_version": modele.SCHEMA_VERSION,
        "event_id": f"{machine.machine_id}-{ts_ms}",
        "machine_id": machine.machine_id,
        "event_ts": modele.iso_utc(ts_ms),
        **{c: float(m[c][0]) for c in modele.CAPTEURS},
    }


def rendre_invalide(msg: dict, rng: np.random.Generator) -> tuple[dict, bool]:
    """Anomalies volontaires, mêmes types que l'historique.
    Retourne (message, doublon) : doublon=True -> le message sera envoyé deux fois."""
    type_anomalie = rng.integers(4)
    if type_anomalie == 0:
        msg[str(rng.choice(modele.CAPTEURS))] = None
    elif type_anomalie == 1:
        msg["temperature_c"] = 999.0
    elif type_anomalie == 3:
        msg["machine_id"] = "M-999"
        msg["event_id"] = "M-999-" + msg["event_id"].split("-")[-1]
    return msg, type_anomalie == 2


def main() -> None:
    a = lire_arguments()
    rng = np.random.default_rng([a.seed, 2])
    machines = modele.generer_catalogue(a.nb_machines, a.seed)
    etats = {m.machine_id: Etat() for m in machines}

    # Probabilité qu'une machine en marche commence à se dégrader à un tick donné
    ticks_par_heure = 3600 / a.intervalle_s
    p_debut_panne = a.pannes_par_heure / (len(machines) * ticks_par_heure)

    # Producteur Kafka : compression lz4, idempotent (pas de doublon technique en cas de retry)
    producteur = Producer({
        "bootstrap.servers": a.bootstrap,
        "compression.type": "lz4",
        "enable.idempotence": True,
        "linger.ms": 100,
        "client.id": "simulateur-iot",
    })
    fichier_pannes = Path(a.sortie_pannes)
    fichier_pannes.parent.mkdir(parents=True, exist_ok=True)
    heartbeat = Path("/tmp/heartbeat")  # lu par le healthcheck Docker

    arret_demande = False

    def arreter(*_):
        nonlocal arret_demande
        arret_demande = True
    signal.signal(signal.SIGTERM, arreter)
    signal.signal(signal.SIGINT, arreter)

    # Métriques Prometheus : dernière valeur de chaque capteur, état de chaque machine,
    # nombre de relevés et de pannes (tableau de bord Grafana « temps réel »)
    metriques.decrire("predimaint_capteur_valeur", "Dernière valeur envoyée par capteur")
    metriques.decrire("predimaint_machine_etat", "État simulé : 0 marche, 1 dégradation, 2 arrêt")
    metriques.decrire("predimaint_releves_envoyes_total", "Relevés envoyés à Kafka", "counter")
    metriques.decrire("predimaint_pannes_total", "Pannes simulées", "counter")
    metriques.demarrer_serveur(PORT_METRIQUES)

    print(f"Simulateur : {len(machines)} machines -> {a.topic} ({a.bootstrap}), "
          f"1 relevé / {a.intervalle_s:g} s / machine, ~{a.pannes_par_heure:g} pannes/h", flush=True)
    nb_envoyes, prochain_tick = 0, time.time()

    while not arret_demande:
        maintenant = time.time()
        # --- Mode démonstration : dégradation forcée demandée par make demo-panne ---
        for cmd in demo_panne.lire_commandes(Path(a.commandes)):
            e = etats.get(cmd["machine_id"])
            if e is None:
                print(f"[DÉMO] machine inconnue : {cmd['machine_id']}", flush=True)
                continue
            e.phase, e.type_panne, e.demo = "degradation", cmd["type_panne"], True
            e.debut_degradation, e.fin_degradation = maintenant, maintenant + cmd["duree_s"]
            print(f"[DÉMO] {cmd['machine_id']} : dégradation forcée « {cmd['type_panne']} » sur "
                  f"{cmd['duree_s']:.0f} s, puis panne", flush=True)
        for machine in machines:
            e = etats[machine.machine_id]

            # --- Machine à l'arrêt : redémarre quand la réparation est finie ---
            if e.phase == "arret":
                if maintenant < e.fin_arret:
                    continue          # aucun relevé pendant la réparation
                e.phase = "marche"

            # --- Début éventuel d'une dégradation ---
            if e.phase == "marche" and rng.random() < p_debut_panne:
                e.phase, e.type_panne = "degradation", modele.tirer_type_panne(machine, rng)
                e.debut_degradation, e.fin_degradation = maintenant, maintenant + a.duree_degradation_s
                print(f"[DÉGRADATION] {machine.machine_id} ({machine.type_machine}) : {e.type_panne}", flush=True)

            # --- Fin de la dégradation = PANNE ---
            if e.phase == "degradation" and maintenant >= e.fin_degradation:
                e.nb_pannes += 1
                panne = {
                    "panne_id": f"PL-{machine.machine_id}-{int(maintenant)}",
                    "machine_id": machine.machine_id,
                    "date_panne": modele.iso_utc(int(maintenant * 1000)),
                    "type_panne": e.type_panne,
                    "duree_arret_min": max(1, round(a.duree_arret_s / 60)),  # entier, comme pannes.parquet
                }
                with fichier_pannes.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(panne) + "\n")
                print(f"[PANNE]{' (démo)' if e.demo else ''} {json.dumps(panne)}", flush=True)
                metriques.ajouter("predimaint_pannes_total", site=machine.site, type_panne=e.type_panne)
                e.phase, e.fin_arret, e.demo = "arret", maintenant + a.duree_arret_s, False
                continue

            # --- Envoi du relevé ---
            msg = construire_message(machine, e, maintenant, rng)
            doublon, anomalie = False, rng.random() < a.taux_anomalies
            if anomalie:
                msg, doublon = rendre_invalide(msg, rng)
            # JSON compact, identique octet pour octet au format produit par Spark pour l'historique
            valeur = json.dumps(msg, separators=(",", ":")).encode("utf-8")
            for _ in range(2 if doublon else 1):
                producteur.produce(a.topic, key=msg["machine_id"].encode(), value=valeur)
                nb_envoyes += 1
                metriques.ajouter("predimaint_releves_envoyes_total", site=machine.site)
            for c in modele.CAPTEURS:   # anomalies injectées exclues des courbes (elles vont en quarantaine)
                if not anomalie and msg.get(c) is not None:
                    metriques.fixer("predimaint_capteur_valeur", msg[c], machine_id=machine.machine_id,
                                    site=machine.site, ligne=machine.ligne, capteur=c)
        for machine in machines:
            metriques.fixer("predimaint_machine_etat", PHASES[etats[machine.machine_id].phase],
                            machine_id=machine.machine_id, site=machine.site)
        producteur.poll(0)
        heartbeat.touch()

        if nb_envoyes and nb_envoyes % (len(machines) * 60) < len(machines):
            print(f"{nb_envoyes} relevés envoyés", flush=True)

        prochain_tick += a.intervalle_s
        time.sleep(max(0.0, prochain_tick - time.time()))

    print("Arrêt demandé : envoi des derniers messages...", flush=True)
    producteur.flush(10)


if __name__ == "__main__":
    main()
