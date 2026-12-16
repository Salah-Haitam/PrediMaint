"""
Smoke test de la Phase 0 : vérifie que toute la chaîne de stockage fonctionne.

    Spark (cluster standalone) -> S3A -> MinIO -> format Delta Lake

Étapes :
  1. crée un petit DataFrame avec les colonnes techniques de Bronze
     (ingestion_ts, source) ;
  2. l'écrit en Delta dans s3a://bronze/_smoke/delta_test ;
  3. le relit et compare le nombre de lignes ;
  4. affiche l'historique Delta (preuve du time travel).

Lancement : make smoke
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CHEMIN = "s3a://bronze/_smoke/delta_test"
NB_LIGNES = 1000

# La configuration (master, Delta, S3A, mémoire) vient de spark-defaults.conf
spark = SparkSession.builder.appName("phase0-smoke-test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. DataFrame de test : machine_id fictif + colonnes techniques Bronze
df = (
    spark.range(NB_LIGNES)
    .withColumn("machine_id", F.concat(F.lit("M-"), (F.col("id") % 10).cast("string")))
    .withColumn("ingestion_ts", F.current_timestamp())
    .withColumn("source", F.lit("smoke_test"))
)

# 2. Écriture Delta sur MinIO (overwrite : le test est rejouable)
df.write.format("delta").mode("overwrite").save(CHEMIN)

# 3. Relecture et contrôle
relu = spark.read.format("delta").load(CHEMIN)
nb = relu.count()
print(f"[SMOKE] lignes écrites = {NB_LIGNES}, lignes relues = {nb}")
assert nb == NB_LIGNES, "Le nombre de lignes relues ne correspond pas !"

# 4. Historique Delta : une version par écriture (time travel)
from delta.tables import DeltaTable  # noqa: E402  (API Python de Delta)

print("[SMOKE] Historique Delta :")
DeltaTable.forPath(spark, CHEMIN).history().select("version", "timestamp", "operation").show(truncate=False)

print("[SMOKE] OK : Spark -> S3A -> MinIO -> Delta fonctionne.")
spark.stop()
