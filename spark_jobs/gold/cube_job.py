"""
Job BATCH de reconstruction du cube Gold (lancé par Airflow, Phase 5, ou à la main) :
    make spark-job JOB=gold/cube_job.py

Il appelle EXACTEMENT la même fonction que la requête streaming (gold/cube.py) :
une seule logique, deux déclencheurs.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
from common import config
from gold import cube

spark = config.session("gold-cube")
for table, n in cube.construire(spark).items():
    print(f"[GOLD cube] {table:20} {n:>8} lignes")
spark.stop()
