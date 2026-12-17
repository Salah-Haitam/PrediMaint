# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# Construit docs/rapport/rapport.pdf et docs/rapport/rapport.docx à partir de
# docs/rapport/rapport.md (source unique, lisible sur GitHub).
#
#   outils/livrables/.venv/Scripts/python construire_rapport.py      (depuis outils/livrables)
#
# Étapes :
#   1. les blocs Mermaid du rapport sont rendus en PNG (mermaid-cli, fond blanc) ;
#   2. les marqueurs \newpage (prévus pour LaTeX) sont retirés : le cahier des charges demande 15 à 20 pages ;
#   3. PDF : pandoc -> HTML (modele_rapport.html + rapport.css) -> Chromium (imprimer_pdf.mjs),
#      en deux passages : le second ajoute les numéros de page dans la table des matières ;
#   4. Word : pandoc -> DOCX avec un document de référence généré ici
#      (corps 11 pt, A4, numéro de page en pied de page, table des matières après la page de titre).
# Pas de LaTeX : tout passe par pandoc (pypandoc-binary) et le Chromium de Playwright.
# =============================================================================
import re
import subprocess
import sys
import zipfile
from pathlib import Path

import pypandoc
from pypdf import PdfReader

ICI = Path(__file__).resolve().parent
RACINE = ICI.parent.parent
DOSSIER_RAPPORT = RACINE / "docs" / "rapport"
SOURCE = DOSSIER_RAPPORT / "rapport.md"
BUILD = ICI / "build"
PANDOC = pypandoc.get_pandoc_path()
NPX = "npx.cmd" if sys.platform == "win32" else "npx"

# PDF : pas de saut forcé (le cahier des charges demande 15 à 20 pages) ; les titres de niveau 1 restent bien détachés
SAUT_HTML = "\n"
SAUT_WORD = '\n```{=openxml}\n<w:p><w:r><w:br w:type="page"/></w:r></w:p>\n```\n'


def lancer(cmd, **kw):
    """Lance une commande et s'arrête au premier échec."""
    print("$", " ".join(str(c) for c in cmd))
    subprocess.run(cmd, check=True, **kw)


def rendre_mermaid(texte):
    """Remplace chaque bloc ```mermaid par une image PNG rendue par mermaid-cli."""
    blocs = re.findall(r"```mermaid\n(.*?)```", texte, flags=re.S)
    for i, code in enumerate(blocs, 1):
        mmd, png = BUILD / f"mermaid_{i}.mmd", BUILD / f"mermaid_{i}.png"
        mmd.write_text(code, encoding="utf-8")
        lancer([NPX, "mmdc", "-i", mmd, "-o", png, "-b", "white", "-s", "3", "-q"], cwd=ICI)
        # chemin relatif au dossier du rapport (pandoc est lancé depuis docs/rapport)
        relatif = Path("..", "..", "outils", "livrables", "build", png.name).as_posix()
        texte = texte.replace(f"```mermaid\n{code}```", f"![]({relatif})", 1)
    return texte


def preparer(saut):
    """Source Markdown adaptée à une cible : Mermaid en images, sauts de page."""
    texte = rendre_mermaid(SOURCE.read_text(encoding="utf-8"))
    return texte.replace("\n\\newpage\n", saut)


# --------------------------------------------------------------------------- PDF
def numeroter_toc(html, pages):
    """Ajoute le numéro de page à chaque entrée de la table des matières."""
    def remplacer(m):
        ident, titre = m.group(1), m.group(2)
        num = pages.get(ident, "")
        return f'<a href="#{ident}" id="toc-{ident}"><span class="texte">{titre}</span><span class="num">{num}</span></a>'
    return re.sub(r'<a href="#([^"]+)" id="toc-[^"]+">(.*?)</a>', remplacer, html, flags=re.S)


def normaliser(t):
    return re.sub(r"[^0-9a-zàâäéèêëîïôöùûüç]", "", t.lower())


def pages_des_titres(pdf, entrees):
    """Retrouve dans le PDF la page de chaque titre (recherche dans l'ordre du document)."""
    textes = [normaliser(p.extract_text() or "") for p in PdfReader(pdf).pages]
    titres = [(i, normaliser(re.sub(r"<[^>]+>", "", t))) for i, t in entrees]
    # la table des matières se termine à la première page qui contient le dernier titre ; le corps commence après
    debut = next(n for n, t in enumerate(textes) if titres[-1][1][:40] in t) + 1
    resultat, courant = {}, debut
    for ident, titre in titres:
        for n in range(courant, len(textes)):
            if titre[:40] in textes[n]:
                resultat[ident], courant = n + 1, n
                break
    return resultat, len(textes)


def construire_pdf():
    md = BUILD / "rapport_html.md"
    md.write_text(preparer(SAUT_HTML), encoding="utf-8")
    html = BUILD / "rapport.html"
    lancer([PANDOC, md, "-o", html, "--standalone", "--embed-resources", "--toc", "--toc-depth=2",
            "--template", ICI / "modele_rapport.html", "--css", ICI / "rapport.css",
            "--resource-path", DOSSIER_RAPPORT], cwd=DOSSIER_RAPPORT)
    pdf = DOSSIER_RAPPORT / "rapport.pdf"
    source = html.read_text(encoding="utf-8")
    entrees = re.findall(r'<a href="#([^"]+)" id="toc-[^"]+">(.*?)</a>', source, flags=re.S)
    # passage 1 : sans numéros (mêmes dimensions : un emplacement vide est réservé)
    html.write_text(numeroter_toc(source, {i: "00" for i, _ in entrees}), encoding="utf-8")
    lancer(["node", ICI / "imprimer_pdf.mjs", html, pdf], cwd=ICI)
    pages, total = pages_des_titres(pdf, entrees)
    # passage 2 : avec les numéros de page
    html.write_text(numeroter_toc(source, pages), encoding="utf-8")
    lancer(["node", ICI / "imprimer_pdf.mjs", html, pdf], cwd=ICI)
    manquants = [t for i, t in entrees if i not in pages]
    print(f"[rapport.pdf] {len(PdfReader(pdf).pages)} pages ; titres sans numéro : {manquants or 'aucun'}")


# -------------------------------------------------------------------------- DOCX
PIED = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<w:ftr xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
  <w:p><w:pPr><w:jc w:val="center"/></w:pPr>
    <w:r><w:rPr><w:sz w:val="18"/></w:rPr><w:t xml:space="preserve">PrediMaint — rapport technique — page </w:t></w:r>
    <w:r><w:rPr><w:sz w:val="18"/></w:rPr><w:fldChar w:fldCharType="begin"/></w:r>
    <w:r><w:rPr><w:sz w:val="18"/></w:rPr><w:instrText xml:space="preserve"> PAGE </w:instrText></w:r>
    <w:r><w:rPr><w:sz w:val="18"/></w:rPr><w:fldChar w:fldCharType="separate"/></w:r>
    <w:r><w:rPr><w:sz w:val="18"/></w:rPr><w:t>1</w:t></w:r>
    <w:r><w:rPr><w:sz w:val="18"/></w:rPr><w:fldChar w:fldCharType="end"/></w:r>
  </w:p>
</w:ftr>"""


def document_reference():
    """Document Word de référence : corps 11 pt, A4, pied de page numéroté, saut avant la table des matières."""
    defaut = BUILD / "reference_defaut.docx"
    with open(defaut, "wb") as f:
        f.write(subprocess.run([PANDOC, "--print-default-data-file", "reference.docx"],
                               check=True, capture_output=True).stdout)
    ref = BUILD / "reference.docx"
    with zipfile.ZipFile(defaut) as zin, zipfile.ZipFile(ref, "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            data = zin.read(item.filename).decode("utf-8") if item.filename.endswith((".xml", ".rels")) else zin.read(item.filename)
            if item.filename == "word/styles.xml":
                data = data.replace('<w:sz w:val="24" />\n        <w:szCs w:val="24" />',
                                    '<w:sz w:val="22" />\n        <w:szCs w:val="22" />', 1)       # corps 11 pt
                data = data.replace('w:val="en-US" w:eastAsia', 'w:val="fr-FR" w:eastAsia', 1)
                # la table des matières commence sur une nouvelle page (après la page de titre)
                data = re.sub(r'(w:styleId="TOCHeading">.*?<w:pPr>)', r'\1<w:pageBreakBefore />', data, count=1, flags=re.S)
            elif item.filename == "word/document.xml":
                data = data.replace("<w:sectPr>",
                                    '<w:sectPr><w:footerReference w:type="default" r:id="rIdPied"/>'
                                    '<w:pgSz w:w="11906" w:h="16838"/>'
                                    '<w:pgMar w:top="1247" w:right="1134" w:bottom="1247" w:left="1134" '
                                    'w:header="567" w:footer="567" w:gutter="0"/>', 1)
            elif item.filename == "word/_rels/document.xml.rels":
                data = data.replace("</Relationships>",
                                    '<Relationship Id="rIdPied" Type="http://schemas.openxmlformats.org/officeDocument/'
                                    '2006/relationships/footer" Target="footer1.xml"/></Relationships>')
            elif item.filename == "[Content_Types].xml":
                data = data.replace("</Types>",
                                    '<Override PartName="/word/footer1.xml" ContentType="application/vnd.openxmlformats-'
                                    'officedocument.wordprocessingml.footer+xml"/></Types>')
            elif item.filename == "word/settings.xml":
                # Word propose de mettre à jour la table des matières à l'ouverture
                data = re.sub(r"(<w:settings[^>]*>)", r'\1<w:updateFields w:val="true"/>', data, count=1)
            zout.writestr(item, data)
        zout.writestr("word/footer1.xml", PIED)
    return ref


def construire_docx():
    texte = preparer("\n")   # comme le PDF : pas de saut forcé entre les sections (15 à 20 pages)
    # page de titre Word : le module et l'école passent dans le sous-titre ; le corps commence sur une nouvelle page
    entete, corps = texte.split("\n---\n", 1)
    meta = dict(re.findall(r'^(\w+): "(.*)"$', entete, flags=re.M))
    entete = re.sub(r'^subtitle: .*$',
                    lambda _: "subtitle: |\n  " + meta["subtitle"] + "\\\n  Rapport technique\\\n  "
                    + meta["module"] + "\\\n  " + meta["ecole"], entete, flags=re.M)
    md = BUILD / "rapport_docx.md"
    md.write_text(entete + "\n---\n" + SAUT_WORD + corps, encoding="utf-8")
    sortie = DOSSIER_RAPPORT / "rapport.docx"
    lancer([PANDOC, md, "-o", sortie, "--toc", "--toc-depth=2", "-M", "toc-title=Table des matières",
            "--reference-doc", document_reference(), "--resource-path", DOSSIER_RAPPORT], cwd=DOSSIER_RAPPORT)
    print(f"[rapport.docx] {sortie.stat().st_size // 1024} Ko")


if __name__ == "__main__":
    BUILD.mkdir(exist_ok=True)
    cibles = sys.argv[1:] or ["pdf", "docx"]
    if "pdf" in cibles:
        construire_pdf()
    if "docx" in cibles:
        construire_docx()
