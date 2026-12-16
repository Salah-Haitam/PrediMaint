"""
APPLICATION STREAMING UNIQUE (architecture Kappa).

Un seul driver Spark (conteneur spark-streaming, 1 Go) qui porte toutes les
requêtes Structured Streaming du lakehouse :
  - Bronze : Kafka -> tables Delta brutes            (bronze/bronze.py)
  - Silver : Kafka -> données typées, contrôlées par Great Expectations,
             pseudonymisées ; rejets en quarantaine  (silver/capteurs.py, silver/cdc.py)
  - Gold   : Silver -> agrégats temps réel            (Phase 3)

L'application est plafonnée à 2 cœurs (spark.cores.max) : les 2 autres cœurs du
worker restent libres pour les jobs batch d'Airflow.
"""
from bronze import bronze
from common import config
from silver import capteurs as silver_capteurs
from silver import cdc as silver_cdc


def main() -> None:
    spark = config.session("predimaint-streaming")
    print(f"[STREAMING] LOGIC_VERSION={config.logic_version()} (Silver/Gold), Bronze v{config.BRONZE_VERSION}")

    requetes = bronze.demarrer(spark)
    requetes.append(silver_cdc.demarrer(spark))       # dimensions d'abord (référentiel)
    requetes.append(silver_capteurs.demarrer(spark))
    for q in requetes:
        print(f"[STREAMING] requête démarrée : {q.name}")

    # Bloque jusqu'à l'arrêt d'une requête (erreur) : le conteneur redémarre alors
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
