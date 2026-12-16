#!/usr/bin/env bash
# =============================================================================
# Raccourci pour "docker compose" avec les deux fichiers d'environnement :
#   .env                -> secrets (non versionné)
#   docker/versions.env -> versions des images (versionné)
# Exemple : ./scripts/compose.sh ps
#           ./scripts/compose.sh logs -f kafka
# (Un simple "docker compose ps" échouerait : il ne connaît pas versions.env.)
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
# Git Bash (Windows) convertit les chemins /opt/... en C:/Program Files/Git/opt/...
# avant de les passer à docker.exe : on désactive cette conversion.
export MSYS_NO_PATHCONV=1
exec docker compose --env-file .env --env-file docker/versions.env "$@"
