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
#      (corps 11 pt, A4, numéro de page en pied de page, table des matières après la page de titre),
#      puis finition : logo EMSI sur la page de titre, schéma détaillé sur une page paysage, et table des
#      matières REMPLIE (entrées et numéros de page). Les numéros sont lus sur un export PDF du DOCX fait par
#      Word ou WPS (docx_en_pdf.ps1) ; sans l'un des deux, Word remplit la table à l'ouverture (updateFields).
# Le logo (logo_emsi.png) et le sommaire font partie de la construction : « make rapport » les produit à chaque fois.
# Pas de LaTeX : tout passe par pandoc (pypandoc-binary) et le Chromium de Playwright.
# =============================================================================
import html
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
LOGO = ICI / "logo_emsi.png"   # logo de l'EMSI (433 x 116 px), sur la page de titre du PDF et du Word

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
            "-M", f"logo={LOGO.as_posix()}", "--resource-path", DOSSIER_RAPPORT], cwd=DOSSIER_RAPPORT)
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
    finaliser_docx(sortie)
    print(f"[rapport.docx] {sortie.stat().st_size // 1024} Ko")


# ------------------------------------------------------------- finition du DOCX
LOGO_XML = (
    '<w:p><w:pPr><w:spacing w:before="0" w:after="480" /><w:jc w:val="center" /></w:pPr><w:r><w:drawing>'
    '<wp:inline distT="0" distB="0" distL="0" distR="0"><wp:extent cx="2880000" cy="771547" />'
    '<wp:effectExtent l="0" t="0" r="0" b="0" /><wp:docPr id="9001" name="Logo EMSI" descr="Logo de l\'EMSI" />'
    '<wp:cNvGraphicFramePr><a:graphicFrameLocks noChangeAspect="1" /></wp:cNvGraphicFramePr><a:graphic>'
    '<a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture"><pic:pic><pic:nvPicPr>'
    '<pic:cNvPr id="9001" name="logo_emsi.png" /><pic:cNvPicPr /></pic:nvPicPr><pic:blipFill>'
    '<a:blip r:embed="rIdLogoEmsi" /><a:stretch><a:fillRect /></a:stretch></pic:blipFill><pic:spPr bwMode="auto">'
    '<a:xfrm><a:off x="0" y="0" /><a:ext cx="2880000" cy="771547" /></a:xfrm><a:prstGeom prst="rect"><a:avLst />'
    '</a:prstGeom></pic:spPr></pic:pic></a:graphicData></a:graphic></wp:inline></w:drawing></w:r></w:p>')

# styles des entrées de la table des matières (niveau 2 en retrait)
STYLES_TOC = ('<w:style w:type="paragraph" w:styleId="TOC1"><w:name w:val="toc 1" /><w:basedOn w:val="Normal" />'
              '<w:next w:val="Normal" /><w:uiPriority w:val="39" /><w:unhideWhenUsed /></w:style>'
              '<w:style w:type="paragraph" w:styleId="TOC2"><w:name w:val="toc 2" /><w:basedOn w:val="Normal" />'
              '<w:next w:val="Normal" /><w:uiPriority w:val="39" /><w:unhideWhenUsed /><w:pPr><w:ind w:left="420" />'
              '</w:pPr></w:style>')

MARGES = '<w:pgMar w:top="1247" w:right="1134" w:bottom="1247" w:left="1134" w:header="567" w:footer="567" w:gutter="0"/>'
LARGEUR_PAYSAGE_EMU = (16838 - 2 * 1134) * 635   # largeur utile d'une page A4 paysage (twips -> EMU)


def entree_toc(ident, niveau, texte, page):
    """Une ligne de la table des matières : lien vers le titre, points de conduite, numéro de page (champ PAGEREF)."""
    r = lambda x: f"<w:r>{x}</w:r>"
    return (f'<w:p><w:pPr><w:pStyle w:val="TOC{niveau}" /><w:tabs><w:tab w:val="right" w:leader="dot" w:pos="9638" />'
            '</w:tabs></w:pPr>'
            + r('<w:fldChar w:fldCharType="begin" />') + r(f'<w:instrText xml:space="preserve"> HYPERLINK \\l "{ident}" </w:instrText>')
            + r('<w:fldChar w:fldCharType="separate" />') + r(f'<w:t xml:space="preserve">{texte}</w:t>') + r("<w:tab />")
            + r('<w:fldChar w:fldCharType="begin" />') + r(f'<w:instrText xml:space="preserve"> PAGEREF {ident} \\h </w:instrText>')
            + r('<w:fldChar w:fldCharType="separate" />') + r(f"<w:t>{page}</w:t>") + r('<w:fldChar w:fldCharType="end" />')
            + r('<w:fldChar w:fldCharType="end" />') + "</w:p>")


def ecrire_toc(doc, titres, pages):
    """Remplace le champ TOC vide de pandoc (ou une table déjà remplie) par les entrées et leurs numéros."""
    lignes = [entree_toc(i, n, t, pages.get(i, "")) for i, n, t in titres]
    debut = ('<w:r><w:fldChar w:fldCharType="begin" /></w:r><w:r><w:instrText xml:space="preserve">'
             'TOC \\o &quot;1-2&quot; \\h \\z \\u</w:instrText></w:r><w:r><w:fldChar w:fldCharType="separate" /></w:r>')
    lignes[0] = lignes[0].replace("</w:pPr>", "</w:pPr>" + debut, 1)   # le champ TOC englobe toutes les entrées
    lignes.append('<w:p><w:r><w:fldChar w:fldCharType="end" /></w:r></w:p>')
    contenu = re.search(r'(<w:sdtContent><w:p><w:pPr><w:pStyle w:val="TOCHeading" />.*?</w:p>)(.*?)(</w:sdtContent>)', doc, re.S)
    return doc[:contenu.start(2)] + "".join(lignes) + doc[contenu.end(2):]


def page_paysage(doc):
    """Met le schéma d'architecture détaillé (titre de l'annexe C, figure, légende) dans une section A4 paysage, à pleine largeur."""
    pied = re.search(r'<w:footerReference [^>]*/>', doc).group(0)
    i = doc.find('descr="Schéma d’architecture détaillé')
    debut = doc.rfind("<w:p>", 0, i)
    # si la figure suit un titre (annexe C), le titre et son signet passent aussi sur la page paysage
    titre = re.search(r'<w:bookmarkStart w:id="\d+" w:name="[^"]+" />\s*<w:p><w:pPr><w:pStyle w:val="Heading1" />'
                      r'(?:(?!<w:p>).)*?</w:p>\s*$', doc[:debut], re.S)
    if titre:
        debut = titre.start()
    fin = doc.find("</w:p>", doc.find('w:val="ImageCaption"', i)) + len("</w:p>")
    figure = doc[debut:fin]
    cx, cy = map(int, re.search(r'<wp:extent cx="(\d+)" cy="(\d+)"', figure).groups())
    nx, ny = LARGEUR_PAYSAGE_EMU, round(LARGEUR_PAYSAGE_EMU * cy / cx)
    figure = figure.replace(f'cx="{cx}" cy="{cy}"', f'cx="{nx}" cy="{ny}"')
    portrait = f'<w:p><w:pPr><w:sectPr>{pied}<w:pgSz w:w="11906" w:h="16838"/>{MARGES}</w:sectPr></w:pPr></w:p>'
    paysage = (f'<w:p><w:pPr><w:sectPr>{pied}<w:pgSz w:w="16838" w:h="11906" w:orient="landscape"/>{MARGES}'
               '</w:sectPr></w:pPr></w:p>')
    # une section se termine par le paragraphe qui porte ses propriétés : portrait avant la figure, paysage après
    suite = doc[fin:]
    if "<w:p>" not in suite.split("<w:sectPr>")[0]:
        # figure en fin de document (annexe C) : c'est la dernière section du corps qui passe en paysage
        # (un paragraphe de section en plus laisserait une page blanche à la fin)
        suite = re.sub(r'<w:pgSz [^>]*/>', '<w:pgSz w:w="16838" w:h="11906" w:orient="landscape" />', suite, count=1)
        return doc[:debut] + portrait + figure + suite
    return doc[:debut] + portrait + figure + paysage + suite


def docx_en_pdf(docx, pdf):
    """Export PDF du DOCX par Word ou WPS (Windows) ; False si aucun des deux n'est disponible."""
    if sys.platform != "win32":
        return False
    r = subprocess.run(["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", ICI / "docx_en_pdf.ps1",
                        docx, pdf], capture_output=True, text=True)
    print(r.stdout.strip() or r.stderr.strip())
    return r.returncode == 0 and Path(pdf).exists()


def finaliser_docx(sortie):
    """Logo, page paysage, table des matières remplie (numéros lus sur un export PDF du DOCX)."""
    with zipfile.ZipFile(sortie) as z:
        parties = {n: z.read(n) for n in z.namelist()}
    doc = parties["word/document.xml"].decode("utf-8")
    doc = doc.replace("<w:body>", "<w:body>" + LOGO_XML, 1)
    doc = page_paysage(doc)
    # ordre imposé par le schéma OOXML dans la dernière section : footnotePr juste après les pieds de page
    doc = re.sub(r'(<w:sectPr>\s*<w:footerReference [^>]*/>)((?:(?!</w:sectPr>).)*?)(<w:footnotePr>.*?</w:footnotePr>)',
                 r'\1\3\2', doc, flags=re.S)
    rels = parties["word/_rels/document.xml.rels"].decode("utf-8")
    parties["word/_rels/document.xml.rels"] = rels.replace("</Relationships>", (
        '<Relationship Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/image" '
        'Id="rIdLogoEmsi" Target="media/logo_emsi.png" /></Relationships>')).encode("utf-8")
    types = parties["[Content_Types].xml"].decode("utf-8")
    if 'Extension="png"' not in types:
        types = types.replace("<Default ", '<Default Extension="png" ContentType="image/png" /><Default ', 1)
    parties["[Content_Types].xml"] = types.encode("utf-8")
    parties["word/media/logo_emsi.png"] = LOGO.read_bytes()
    styles = parties["word/styles.xml"].decode("utf-8")
    if 'w:styleId="TOC1"' not in styles:
        styles = styles.replace("</w:styles>", STYLES_TOC + "</w:styles>")
    parties["word/styles.xml"] = styles.encode("utf-8")
    # titres de niveau 1 et 2 : signet (cible du lien) + texte
    titres = [(ident, int(niv), html.unescape(re.sub(r"<[^>]+>", "", contenu)))
              for ident, niv, contenu in re.findall(
                  r'<w:bookmarkStart w:id="\d+" w:name="([^"]+)" />\s*<w:p><w:pPr><w:pStyle w:val="Heading([12])" />'
                  r'</w:pPr>(.*?)</w:p>', doc, re.S)]
    titres = [(i, n, html.escape(t, quote=False)) for i, n, t in titres]

    def ecrire(document):
        with zipfile.ZipFile(sortie, "w", zipfile.ZIP_DEFLATED) as z:
            for nom, data in parties.items():
                z.writestr(nom, document.encode("utf-8") if nom == "word/document.xml" else data)

    # passage 1 : numéros provisoires de même largeur ; export PDF ; lecture de la page de chaque titre
    ecrire(ecrire_toc(doc, titres, {i: "00" for i, _, _ in titres}))
    pdf = BUILD / "rapport_docx.pdf"
    pdf.unlink(missing_ok=True)
    if docx_en_pdf(sortie, pdf):
        pages, total = pages_des_titres(pdf, [(i, html.unescape(t)) for i, _, t in titres])
        ecrire(ecrire_toc(doc, titres, pages))
        manquants = [t for i, _, t in titres if i not in pages]
        print(f"[rapport.docx] table des matières : {len(titres)} entrées, {total} pages ; sans numéro : {manquants or 'aucun'}")
    else:
        # pas de Word ni de WPS : entrées sans numéro, Word met la table à jour à l'ouverture (updateFields)
        ecrire(ecrire_toc(doc, titres, {}))
        print("[rapport.docx] Word/WPS indisponible : numéros de page calculés par Word à l'ouverture")


if __name__ == "__main__":
    BUILD.mkdir(exist_ok=True)
    cibles = sys.argv[1:] or ["pdf", "docx"]
    if "pdf" in cibles:
        construire_pdf()
    if "docx" in cibles:
        construire_docx()
