#!/usr/bin/env bash
# =============================================================================
# Mode soutenance : gel de la plateforme (make freeze-demo / unfreeze-demo, état dans make demo)
#   bash scripts/gel_demo.sh gel     met le DAG nocturne en pause et fixe la version du modèle
#                                    utilisée par le scoring de démo (alias MLflow « demo »)
#   bash scripts/gel_demo.sh degel   retire l'alias « demo » et réactive le DAG
#   bash scripts/gel_demo.sh etat    affiche si la plateforme est gelée et quelle version est utilisée
#
# Pourquoi : un réentraînement nocturne peut promouvoir un nouveau champion (seuil différent,
# délai d'alerte différent) entre la répétition de la veille et la soutenance. Gelée, la plateforme
# garde exactement le modèle mesuré la veille.
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."

MODELE="predimaint_panne_24h"
ALIAS="demo"                       # lu par spark_jobs/ml/scoring_demo.py
DAG="predimaint_pipeline"
MLFLOW="http://127.0.0.1:5000/api/2.0/mlflow"

airflow() { bash scripts/compose.sh exec -T airflow airflow "$@" 2>/dev/null; }

# Numéro de version derrière un alias MLflow (vide si l'alias n'existe pas)
version_alias() {
  curl -s "$MLFLOW/registered-models/alias?name=$MODELE&alias=$1" \
    | python -c "import json,sys; print(json.load(sys.stdin).get('model_version', {}).get('version', ''))" 2>/dev/null || true
}

# Seuil (tag « seuil ») d'une version
seuil_version() {
  curl -s "$MLFLOW/model-versions/get?name=$MODELE&version=$1" \
    | python -c "import json,sys; t={x['key']: x['value'] for x in json.load(sys.stdin)['model_version'].get('tags', [])}; print(round(float(t['seuil']), 3))" 2>/dev/null || echo "?"
}

dag_en_pause() {
  airflow dags list -o json | python -c "import json,sys; print([d['is_paused'] for d in json.load(sys.stdin) if d['dag_id'] == '$DAG'][0])"
}

executions_en_cours() {
  airflow dags list-runs -d "$DAG" --state running -o json | python -c "import json,sys; print(len(json.load(sys.stdin)))"
}

etat() {
  local pause demo champ
  pause=$(dag_en_pause); demo=$(version_alias "$ALIAS"); champ=$(version_alias champion)
  if [ "$pause" = "True" ] && [ -n "$demo" ]; then
    echo "PLATEFORME GELÉE (mode soutenance) : DAG $DAG en pause ; scoring de démo sur la version $demo (seuil $(seuil_version "$demo"), alias « $ALIAS »)"
  else
    echo "PLATEFORME NON GELÉE : DAG $DAG $([ "$pause" = "True" ] && echo "en pause" || echo "actif (réentraînement à 03:00 UTC)") ;" \
         "alias « $ALIAS » $([ -n "$demo" ] && echo "sur la version $demo" || echo "absent") -> scoring de démo sur $([ -n "$demo" ] && echo "la version $demo" || echo "le champion")"
    echo "  -> la veille de la soutenance : make freeze-demo"
  fi
  echo "champion actuel : version ${champ:-aucune}${champ:+ (seuil $(seuil_version "$champ"))}"
  if [ -n "$demo" ] && [ -n "$champ" ] && [ "$demo" != "$champ" ]; then
    echo "ATTENTION : la version figée ($demo) n'est plus le champion ($champ) ; Superset affiche les prédictions de la"
    echo "            version la plus récente : refaire make freeze-demo, puis remesurer make demo-panne"
  fi
}

case "${1:-etat}" in
  gel)
    n=$(executions_en_cours)
    if [ "$n" != "0" ]; then
      echo "Une exécution du DAG est en cours : elle peut encore promouvoir un champion."
      echo "Attendre sa fin (make airflow-status), puis relancer make freeze-demo."
      exit 1
    fi
    champ=$(version_alias champion)
    [ -n "$champ" ] || { echo "Aucun champion dans MLflow : lancer d'abord le DAG (make airflow-run)."; exit 1; }
    airflow dags pause "$DAG" >/dev/null
    curl -s -X POST "$MLFLOW/registered-models/alias" -H "Content-Type: application/json" \
      -d "{\"name\": \"$MODELE\", \"alias\": \"$ALIAS\", \"version\": \"$champ\"}" >/dev/null
    echo "Gel : DAG $DAG en pause, alias « $ALIAS » -> version $champ."
    etat
    ;;
  degel)
    curl -s -X DELETE "$MLFLOW/registered-models/alias" -H "Content-Type: application/json" \
      -d "{\"name\": \"$MODELE\", \"alias\": \"$ALIAS\"}" >/dev/null
    airflow dags unpause "$DAG" >/dev/null
    echo "Dégel : alias « $ALIAS » retiré, DAG $DAG réactivé."
    echo "(Sans rattrapage, Airflow lance tout de suite la dernière échéance de 03:00 si elle n'a pas tourné.)"
    etat
    ;;
  etat) etat ;;
  *) echo "usage : $0 gel|degel|etat"; exit 2 ;;
esac
