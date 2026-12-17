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
import sys

from bronze import bronze
from common import config
from gold import mesures as gold_mesures
from silver import capteurs as silver_capteurs
from silver import cdc as silver_cdc


def main() -> None:
    spark = config.session("predimaint-streaming")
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
        if minutes_sans_executor >= 3:
            print("[STREAMING] aucun executor depuis 3 min : arrêt pour redémarrage")
            sys.exit(1)
    sys.exit(1)   # une requête s'est arrêtée (exception) : redémarrage


if __name__ == "__main__":
    main()
