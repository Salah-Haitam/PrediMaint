#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# Exporte les diapositives Marp (docs/soutenance.md) en PDF et en PowerPoint.
#   cd outils/livrables && npm ci && bash construire_slides.sh
# Les images (docs/captures/) sont lues sur le disque : --allow-local-files.
# Navigateur : Marp utilise Chrome ou Edge installés sur le poste (CHROME_PATH=... pour en imposer un).
# Le Chromium de Playwright ne convient pas ici : Marp (puppeteer) n'arrive pas à le piloter (délai dépassé).
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")"
for format in pdf pptx; do
  npx marp ../../docs/soutenance.md --allow-local-files --$format -o ../../docs/soutenance.$format
done
echo "Diapositives : $(grep -c '^## ' ../../docs/soutenance.md) (titre compris)"
