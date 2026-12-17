"""
DAG PrediMaint : chaîne batch de bout en bout, une fois par jour (03:00 UTC).

    controles_qualite -> gold_cube -> features -> entrainement -> evaluation -> enregistrement -> scoring

- Le STREAMING (Bronze, Silver, Gold mesures) reste hors d'Airflow : c'est un service
  permanent (spark-streaming). Ce DAG ne fait que le batch qui s'appuie dessus.
- Chaque tâche Spark lance spark-submit depuis ce conteneur (option A) : le driver tourne
  ici, les executors sur le worker (2 cœurs réservés au batch, cf. docs/architecture.md).
- Les tâches s'enchaînent EN SÉRIE (max_active_tasks=1) : un seul job batch à la fois.
- evaluation -> enregistrement : la décision (JSON, dernière ligne affichée) passe par XCom.
- Reprises : 2 nouvelles tentatives par tâche, 3 minutes d'écart ; durée maximale par tâche.

Responsable : Haitam SALAH-EDDINE
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.timetables.trigger import CronTriggerTimetable

JOBS = "/opt/spark_jobs"

# Environnement des tâches : Python et spark-submit du venv Spark (pas celui d'Airflow),
# modules du projet importables (common, ml, quality...). Le reste (identifiants MinIO,
# URL MLflow) vient de l'environnement du conteneur (append_env=True).
ENV_SPARK = {
    "PATH": "/opt/venv-spark/bin:/usr/local/bin:/usr/bin:/bin",
    "PYTHONPATH": f"{JOBS}:/opt",
}


def spark_submit(job: str, arguments: str = "") -> str:
    """Commande spark-submit ; spark.driver.host = IP du conteneur (les executors s'y connectent)."""
    return f"spark-submit --conf spark.driver.host=$(hostname -i) {JOBS}/{job} {arguments}"


with DAG(
    dag_id="predimaint_pipeline",
    description="Qualité -> cube Gold -> features -> entraînement -> évaluation -> registre -> scoring",
    schedule=CronTriggerTimetable("0 3 * * *", timezone="UTC"),
    start_date=datetime(2026, 12, 1),
    catchup=False,                 # pas de rattrapage des jours passés
    max_active_runs=1,
    max_active_tasks=1,            # un seul job Spark batch à la fois
    is_paused_upon_creation=True,  # activé explicitement (make airflow-run)
    default_args={
        "owner": "predimaint",
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
        "execution_timeout": timedelta(minutes=30),
        "env": ENV_SPARK,
        "append_env": True,
    },
    tags=["predimaint", "spark", "mlflow"],
    doc_md=__doc__,
) as dag:

    controles_qualite = BashOperator(
        task_id="controles_qualite",
        bash_command=spark_submit("qualite/controles_lot.py"),
        retries=1,                 # une donnée douteuse ne se corrige pas en réessayant
        doc_md="Great Expectations sur Silver et Gold (unicité, plages, quarantaine < 1 %, fraîcheur).",
    )

    gold_cube = BashOperator(
        task_id="gold_cube",
        bash_command=spark_submit("gold/cube_job.py"),
        doc_md="Étoile, KPI (MTBF, MTTR, disponibilité), ROLLUP et CUBE : même code que le streaming.",
    )

    features = BashOperator(
        task_id="features",
        bash_command=spark_submit("ml/features.py"),
        doc_md="gold/features_ml : fenêtres sur le passé uniquement, label panne < 24 h.",
    )

    entrainement = BashOperator(
        task_id="entrainement",
        bash_command=spark_submit("ml/entrainement.py", "--lot '{{ run_id }}'"),
        execution_timeout=timedelta(minutes=60),
        doc_md="Baseline + régression logistique + GBT, journalisés dans MLflow (tag lot = run_id).",
    )

    evaluation = BashOperator(
        task_id="evaluation",
        bash_command=f"python {JOBS}/ml/registre.py evaluer --lot '{{{{ run_id }}}}'",
        do_xcom_push=True,         # dernière ligne = décision JSON
        doc_md="Meilleur F1 de validation ; contrôles AUC, baseline, champion actuel.",
    )

    enregistrement = BashOperator(
        task_id="enregistrement",
        bash_command=f"python {JOBS}/ml/registre.py enregistrer",
        env={**ENV_SPARK, "DECISION": "{{ ti.xcom_pull(task_ids='evaluation') }}"},
        doc_md="Nouvelle version dans le Model Registry ; alias « champion » si la décision le permet.",
    )

    scoring = BashOperator(
        task_id="scoring",
        bash_command=spark_submit("ml/scoring.py"),
        doc_md="Probabilité de panne < 24 h des 7 derniers jours -> gold/predictions (Superset).",
    )

    controles_qualite >> gold_cube >> features >> entrainement >> evaluation >> enregistrement >> scoring
