"""
APPLICATION STREAMING UNIQUE (architecture Kappa).

Un seul driver Spark (conteneur spark-streaming, 1 Go) qui porte toutes les
requêtes Structured Streaming du lakehouse :
  - Bronze : Kafka -> tables Delta brutes            (bronze/bronze.py)
  - Silver : Kafka -> données typées, contrôlées par Great Expectations,
             pseudonymisées ; rejets en quarantaine  (silver/capteurs.py, silver/cdc.py)
  - Gold   : Silver -> agrégats horaires (watermark sur le live), cube et KPI
             recalculés à chaque changement de la base maintenance (gold/)

L'application est plafonnée à 2 cœurs (spark.cores.max) : les 2 autres cœurs du
worker restent libres pour les jobs batch d'Airflow.
"""
import re
import sys
import time

from pyspark.sql.streaming import StreamingQueryListener

from bronze import bronze
from common import config, metriques
from gold import mesures as gold_mesures
from silver import capteurs as silver_capteurs
from silver import cdc as silver_cdc


PORT_METRIQUES = 9109   # page /metrics lue par Prometheus (Phase 6)


class SuiviPrometheus(StreamingQueryListener):
    """À la fin de chaque micro-batch, publie ses chiffres pour Prometheus/Grafana :
    retard Kafka (offsets pas encore lus), débit, durée du lot, heure du dernier lot.

    Une requête sans nouvelle donnée (historique déjà rejoué, CDC calme) ne lance aucun
    micro-batch : Spark 3.5 émet alors un événement « idle » (toutes les 10 s). On le compte
    comme une preuve de vie (predimaint_streaming_actif_ts), sinon une requête saine mais
    sans données paraîtrait bloquée dans Grafana."""

    def __init__(self):
        super().__init__()
        self.noms = {}                       # id de requête -> nom (l'événement idle n'a pas le nom)

    def onQueryStarted(self, event):
        nom = event.name or "sans_nom"
        self.noms[str(event.id)] = nom
        metriques.fixer("predimaint_streaming_actif_ts", time.time(), requete=nom)

    def onQueryProgress(self, event):
        p = event.progress
        nom = p.name or "sans_nom"
        maintenant = time.time()
        metriques.fixer("predimaint_streaming_lignes_lot", p.numInputRows, requete=nom)
        metriques.fixer("predimaint_streaming_debit_entree", p.inputRowsPerSecond or 0, requete=nom)
        metriques.fixer("predimaint_streaming_debit_traitement", p.processedRowsPerSecond or 0, requete=nom)
        metriques.fixer("predimaint_streaming_duree_lot_ms", p.batchDuration, requete=nom)
        metriques.fixer("predimaint_streaming_dernier_lot_ts", maintenant, requete=nom)
        metriques.fixer("predimaint_streaming_actif_ts", maintenant, requete=nom)
        metriques.ajouter("predimaint_streaming_lignes_total", p.numInputRows, requete=nom)
        for source in p.sources:
            # Source Kafka : Spark mesure le retard sur le dernier offset de chaque partition
            retard = (source.metrics or {}).get("maxOffsetsBehindLatest")
            if retard is not None:
                topics = re.findall(r"Subscribe\[(.*?)\]", source.description)
                metriques.fixer("predimaint_streaming_lag_offsets", float(retard), requete=nom,
                                topics=topics[0] if topics else source.description)

    def onQueryIdle(self, event):
        nom = self.noms.get(str(event.id), "sans_nom")
        metriques.fixer("predimaint_streaming_actif_ts", time.time(), requete=nom)

    def onQueryTerminated(self, event):
        pass


def demarrer_metriques(spark) -> None:
    metriques.decrire("predimaint_streaming_lag_offsets", "Retard maximal sur une partition Kafka (messages non lus)")
    metriques.decrire("predimaint_streaming_lignes_lot", "Lignes lues par le dernier micro-batch")
    metriques.decrire("predimaint_streaming_lignes_total", "Lignes lues depuis le démarrage", "counter")
    metriques.decrire("predimaint_streaming_debit_entree", "Lignes par seconde arrivées (dernier lot)")
    metriques.decrire("predimaint_streaming_debit_traitement", "Lignes par seconde traitées (dernier lot)")
    metriques.decrire("predimaint_streaming_duree_lot_ms", "Durée du dernier micro-batch (ms)")
    metriques.decrire("predimaint_streaming_dernier_lot_ts", "Heure (epoch) du dernier micro-batch")
    metriques.decrire("predimaint_streaming_actif_ts", "Heure (epoch) du dernier signe de vie (micro-batch ou idle)")
    metriques.decrire("predimaint_streaming_executors", "Executors attachés au driver streaming")
    metriques.demarrer_serveur(PORT_METRIQUES)
    spark.streams.addListener(SuiviPrometheus())


def main() -> None:
    spark = config.session("predimaint-streaming")
    demarrer_metriques(spark)
    print(f"[STREAMING] LOGIC_VERSION={config.logic_version()} (Silver/Gold), Bronze v{config.BRONZE_VERSION}")

    requetes = bronze.demarrer(spark)
    requetes.append(silver_cdc.demarrer(spark))       # dimensions d'abord (référentiel)
    requetes.append(silver_capteurs.demarrer(spark))
    requetes.extend(gold_mesures.demarrer(spark))
    for q in requetes:
        print(f"[STREAMING] requête démarrée : {q.name}")

    # Boucle de surveillance : on attend l'arrêt d'une requête (erreur), et on vérifie
    # toutes les minutes que des executors sont attachés. Si le driver tourne à vide
    # pendant 3 minutes (executors perdus), on quitte : Docker relance le conteneur
    # (restart: unless-stopped) et les requêtes reprennent depuis leurs checkpoints.
    minutes_sans_executor = 0
    while not spark.streams.awaitAnyTermination(timeout=60):
        # getExecutorMemoryStatus compte aussi le driver : 1 = aucun executor
        nb = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
        minutes_sans_executor = 0 if nb > 0 else minutes_sans_executor + 1
        metriques.fixer("predimaint_streaming_executors", nb)
        if minutes_sans_executor >= 3:
            print("[STREAMING] aucun executor depuis 3 min : arrêt pour redémarrage")
            sys.exit(1)
    sys.exit(1)   # une requête s'est arrêtée (exception) : redémarrage


if __name__ == "__main__":
    main()
