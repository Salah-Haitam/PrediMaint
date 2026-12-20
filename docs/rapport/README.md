# Rapport technique

| Fichier | Rôle |
|---|---|
| `rapport.md` | **source unique** du rapport (lisible sur GitHub, schémas en Mermaid) |
| `rapport.pdf` | version imprimable générée (21 pages) : page de titre avec le logo EMSI, table des matières numérotée, corps 11 pt, numéros de page, schéma détaillé en annexe C (page paysage) |
| `rapport.docx` | version Word générée (même contenu) : logo EMSI, table des matières remplie, annexe C en paysage |
| `conformite_cdc.md` | correspondance exigence du cahier des charges → section et page du rapport |

## Régénérer le PDF et le Word

Après toute modification de `rapport.md` :

```bash
make livrables-outils   # une fois : Node (Playwright, mermaid-cli, Marp) et Python (pandoc, pypdf) dans outils/livrables
make rapport            # = outils/livrables/.venv/Scripts/python outils/livrables/construire_rapport.py
```

Le script (`outils/livrables/construire_rapport.py`) :

1. rend les blocs Mermaid en images PNG (mermaid-cli, fond blanc) ;
2. retire les marqueurs `\newpage` (le cahier des charges demande 15 à 20 pages : les sections s'enchaînent) ;
3. **PDF** : pandoc produit une page HTML (`modele_rapport.html`, `rapport.css`) que Chromium imprime en A4. Un second passage
   lit le PDF (pypdf) pour écrire les numéros de page dans la table des matières ;
4. **Word** : pandoc avec un document de référence généré (corps 11 pt, A4, pied de page numéroté, table des matières sur
   sa propre page), puis finition : logo EMSI (`outils/livrables/logo_emsi.png`), annexe C en paysage, et table des matières
   remplie avec ses numéros de page, lus sur un export PDF du Word fait par Word ou WPS (`docx_en_pdf.ps1`). Sans Word ni WPS,
   les entrées sont écrites sans numéro et Word les calcule à l'ouverture (accepter la mise à jour des champs).

Le logo et les tables des matières sont produits à chaque `make rapport` : il n'y a plus rien à ajouter à la main.

Pas besoin de LaTeX. Les captures d'écran viennent de `docs/captures/` (`make captures`, `make captures-governance`).

## Relecture

- Chaque membre relit et complète **les sections de ses tâches** (voir `docs/fiche_contribution.md`), ainsi que la section 11.
- Les chiffres viennent des contrôles automatiques (`make verif-*`) et de `docs/notes_rapport.md`, qui détaille chaque choix,
  chaque incident et sa correction. Les chiffres doivent rester cohérents avec ces deux sources.
- Après une modification, mettre à jour les numéros de page de `conformite_cdc.md`.
