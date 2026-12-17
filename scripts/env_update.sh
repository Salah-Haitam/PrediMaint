#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# Ajoute à un .env EXISTANT les clés apparues depuis dans .env.example
# (nouveau service, nouveau compte...), avec un secret aléatoire pour chaque
# valeur "change_me_*". Les valeurs déjà présentes ne sont jamais modifiées.
#   make env      (crée .env s'il est absent, sinon le complète)
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
ajoutees=0
while IFS= read -r ligne; do
  case "$ligne" in ''|\#*) continue ;; esac
  cle=${ligne%%=*}
  grep -q "^${cle}=" .env && continue
  valeur=${ligne#*=}
  case "$valeur" in
    change_me_fernet_*)   valeur=$(openssl rand -base64 32 | tr '+/' '-_') ;;   # clé Fernet (32 octets, base64 url)
    change_me_complexe_*) valeur="$(openssl rand -hex 12)Aa1@" ;;               # politique : maj., min., chiffre, spécial
    change_me_*)          valeur=$(openssl rand -hex 16) ;;
  esac
  printf '%s=%s\n' "$cle" "$valeur" >> .env
  echo "  + $cle"
  ajoutees=$((ajoutees + 1))
done < .env.example
echo ".env complété : $ajoutees clé(s) ajoutée(s)."
