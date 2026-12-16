"""
Test de la couche Bronze : Bronze contient-il EXACTEMENT les messages Kafka ?

Pour chaque topic, on compare les couples (partition, offset) :
  - doublons  : lignes Bronze en double (doit valoir 0 : exactly-once)
  - manquants : messages Kafka absents de Bronze, jusqu'au dernier offset déjà
                ingéré dans chaque partition (doit valoir 0 : aucune perte)
  - retard    : messages Kafka pas encore ingérés (0 attendu pour l'historique
                et le CDC une fois le rattrapage fini ; petit pour le live)
Pour les topics CDC compactés, Kafka a pu supprimer d'anciens messages que
Bronze a gardés : Bronze peut donc en contenir PLUS que Kafka (normal).

Lancement : make verif-bronze      Code retour 1 si un contrôle échoue.
"""
import sys

from pyspark.sql import functions as F

from common import config

spark = config.session("verif-bronze")
echec = False
print(f"{'topic':36} {'kafka':>10} {'bronze':>10} {'doublons':>9} {'manquants':>10} {'retard':>8}  verdict")

for topic in config.TOPICS_CAPTEURS + config.TOPICS_CDC:
    kafka = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
             .option("subscribe", topic)
             .option("startingOffsets", "earliest").option("endingOffsets", "latest")
             .load().select("partition", "offset")).cache()
    try:
        bronze = spark.read.format("delta").load(config.table_bronze(topic)).select("partition", "offset").cache()
    except Exception:  # table pas encore créée (aucun message reçu)
        bronze = spark.createDataFrame([], "partition int, offset long")

    nb_kafka, nb_bronze = kafka.count(), bronze.count()
    doublons = nb_bronze - bronze.distinct().count()
    max_ingere = bronze.groupBy("partition").agg(F.max("offset").alias("max_offset"))
    manquants = (kafka.join(max_ingere, "partition")
                 .filter(F.col("offset") <= F.col("max_offset"))
                 .join(bronze, ["partition", "offset"], "left_anti").count())
    retard = kafka.join(bronze, ["partition", "offset"], "left_anti").count()

    compacte = topic in config.TOPICS_CDC
    ok = doublons == 0 and manquants == 0 and (compacte or topic == config.TOPIC_LIVE or nb_bronze == nb_kafka)
    echec |= not ok
    print(f"{topic:36} {nb_kafka:>10} {nb_bronze:>10} {doublons:>9} {manquants:>10} {retard:>8}  "
          f"{'OK' if ok else 'ÉCHEC'}")

spark.stop()
sys.exit(1 if echec else 0)
