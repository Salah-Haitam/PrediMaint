"""
Job Spark BATCH : rejoue l'historique capteurs (Parquet) dans Kafka.

  /data/historique/capteurs/*.parquet  -->  topic iot.sensors.history (lz4)

Pourquoi passer l'historique par Kafka ? Architecture KAPPA : Kafka est le
journal unique. Bronze ne lit QUE Kafka, et le rejeu (make replay) relit
l'historique depuis l'offset 0 comme n'importe quel autre flux.

Points importants :
  - clé du message = machine_id : une machine = une partition Kafka ;
  - les relevés sont triés par (machine_id, event_ts) dans chaque tâche Spark,
    donc ils arrivent dans l'ordre chronologique dans la partition ;
  - valeur = JSON IDENTIQUE au simulateur temps réel (docs/contrats_donnees.md),
    y compris les champs null (ignoreNullFields=false) ;
  - garde-fou : refuse d'écrire si le topic contient déjà des messages
    (sinon tout l'historique serait dupliqué). --force pour passer outre.

Lancement : make load-history (ou make generate-data, qui enchaîne tout)

Responsable : Haitam SALAH-EDDINE
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SCHEMA_VERSION = 1

p = argparse.ArgumentParser()
p.add_argument("--source", default="/data/historique/capteurs")
p.add_argument("--topic", default="iot.sensors.history")
p.add_argument("--bootstrap", default="kafka:9092")
p.add_argument("--force", action="store_true", help="écrire même si le topic n'est pas vide")
args = p.parse_args()

spark = (
    SparkSession.builder.appName("historique-vers-kafka")
    .config("spark.sql.session.timeZone", "UTC")  # horodatages formatés en UTC
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# --- 1. Garde-fou : le topic doit être vide --------------------------------
deja_present = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", args.bootstrap)
    .option("subscribe", args.topic)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
    .limit(1)
    .count()
)
if deja_present and not args.force:
    print(f"[ARRÊT] Le topic {args.topic} contient déjà des messages : l'historique y est "
          f"probablement déjà chargé. Relancer avec --force pour le recharger (doublons !).")
    spark.stop()
    sys.exit(1)

# --- 2. Lecture du Parquet --------------------------------------------------
releves = spark.read.parquet(args.source)
nb = releves.count()
print(f"[HISTORIQUE] {nb:,} relevés à envoyer dans {args.topic}".replace(",", " "))

# --- 3. Construction des messages Kafka (clé + valeur JSON) -----------------
contenu = F.struct(
    F.lit(SCHEMA_VERSION).alias("schema_version"),
    "event_id",
    "machine_id",
    # ISO 8601 UTC à la milliseconde, comme le simulateur : 2026-01-01T10:20:30.123Z
    F.date_format("event_ts", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("event_ts"),
    "temperature_c",
    "vibration_mm_s",
    "pression_bar",
    "vitesse_tr_min",
)
messages = (
    releves
    .repartition(6, "machine_id")                 # une machine = une seule tâche Spark
    .sortWithinPartitions("machine_id", "event_ts")  # ordre chronologique par machine
    .select(
        F.col("machine_id").alias("key"),
        F.to_json(contenu, {"ignoreNullFields": "false"}).alias("value"),
    )
)

# --- 4. Écriture dans Kafka (compression lz4, envoi par lots) ---------------
t0 = time.time()
(
    messages.write.format("kafka")
    .option("kafka.bootstrap.servers", args.bootstrap)
    .option("topic", args.topic)
    .option("kafka.compression.type", "lz4")
    .option("kafka.linger.ms", "50")
    .option("kafka.batch.size", "262144")
    .option("kafka.acks", "all")
    .save()
)
duree = time.time() - t0
print(f"[HISTORIQUE] {nb:,} messages écrits en {duree:.0f} s "
      f"({nb / max(duree, 1):,.0f} msg/s)".replace(",", " "))
spark.stop()
