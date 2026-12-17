#!/usr/bin/env bash
# =============================================================================
# Rejeu KAPPA : nouvelle version de la logique -> Silver et Gold reconstruits
# en relisant Kafka depuis l'offset 0.
#
#   make replay          incrémente LOGIC_VERSION (1 -> 2...)
#   make replay V=1      revient à une version donnée (ses checkpoints existent :
#                        elle reprend là où elle s'était arrêtée)
#
# Pourquoi ça marche : les checkpoints sont rangés par version
# (s3a://checkpoints/<requête>/v<N>/). Une version nouvelle a un checkpoint VIDE,
# donc chaque requête Silver/Gold repart de startingOffsets=earliest.
# Bronze (archive brute, version fixe) n'est pas concerné.
# Les lignes de l'ancienne version restent dans les tables (colonne logic_version) :
# on peut comparer avant/après avec « make replay-rapport ».
#
# Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."

FICHIER=spark_jobs/LOGIC_VERSION
ancienne=$(tr -d '[:space:]' < "$FICHIER")
nouvelle=${1:-$((ancienne + 1))}

if [ "$nouvelle" = "$ancienne" ]; then
  echo "LOGIC_VERSION vaut déjà $ancienne : rien à faire."
  exit 0
fi

echo "Rejeu Kappa : LOGIC_VERSION $ancienne -> $nouvelle"
printf '%s\n' "$nouvelle" > "$FICHIER"

# Le dossier spark_jobs est monté dans le conteneur : il suffit de redémarrer le driver
./scripts/compose.sh --profile processing restart spark-streaming

cat <<EOF

L'application relit Kafka depuis l'offset 0 avec la version $nouvelle
(checkpoints s3a://checkpoints/*/v$nouvelle). Environ 15 minutes pour l'historique.

  Suivre      : make logs S=spark-streaming     (lignes [SILVER ...] et [GOLD ...])
  Comparer    : make replay-rapport             (tableau par version)
  Revenir     : make replay V=$ancienne

Penser à committer $FICHIER : la version de la logique fait partie du code.
EOF
