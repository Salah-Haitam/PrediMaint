# Rapport technique : brouillon Markdown

- `rapport.md` : le rapport complet (≈ 15 à 20 pages une fois mis en page, avec les schémas et les tableaux).
- Les schémas sont écrits en Mermaid. GitHub les affiche directement. Pour un PDF ou un Word, il faut les convertir en images, par exemple :

  ```bash
  npm install -g @mermaid-js/mermaid-cli mermaid-filter
  pandoc rapport.md -F mermaid-filter -o rapport.docx      # Word : mise en page finale (logo EMSI, page de garde)
  pandoc rapport.md -F mermaid-filter -o rapport.pdf --pdf-engine=xelatex -V geometry:margin=2cm
  ```

- Chaque membre relit et complète **les sections de ses tâches** (voir `docs/fiche_contribution.md`), ainsi que la section 11.
- Les chiffres viennent des contrôles automatiques (`make verif-*`) et de `docs/notes_rapport.md`, qui détaille chaque choix,
  chaque incident et sa correction. Les chiffres doivent rester cohérents avec ces deux sources.
