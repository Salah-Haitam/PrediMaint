# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# Exporte un DOCX en PDF avec Microsoft Word ou, à défaut, WPS Office (automatisation COM, Windows).
# Appelé par construire_rapport.py pour lire la page de chaque titre et remplir la table des matières du Word.
#   powershell -File docx_en_pdf.ps1 <entree.docx> <sortie.pdf>
# Code de sortie 1 si ni Word ni WPS n'est installé (la table est alors remplie par Word à l'ouverture).
# =============================================================================
param([Parameter(Mandatory = $true)][string]$Entree, [Parameter(Mandatory = $true)][string]$Sortie)
$ErrorActionPreference = "Stop"
$Entree = (Resolve-Path $Entree).Path
$Sortie = [System.IO.Path]::GetFullPath($Sortie)

foreach ($progId in "Word.Application", "KWps.Application") {
    if ($null -eq [Type]::GetTypeFromProgID($progId)) { continue }
    $app = New-Object -ComObject $progId
    try { $app.DisplayAlerts = 0 } catch {}
    $avant = $app.Documents.Count
    # lecture seule : le DOCX produit par pandoc n'est jamais réécrit par Word ou WPS
    $doc = $app.Documents.Open($Entree, $false, $true)
    try {
        $doc.Repaginate()
        $doc.ExportAsFixedFormat($Sortie, 17)   # 17 = PDF
    } finally {
        $doc.Close($false)
        # on ne ferme l'application que si elle n'avait aucun document ouvert avant nous
        if ($avant -eq 0 -and $app.Documents.Count -eq 0) { $app.Quit() }
        [System.Runtime.InteropServices.Marshal]::ReleaseComObject($app) | Out-Null
    }
    Write-Output "[docx_en_pdf] $progId : $Sortie"
    exit 0
}
Write-Output "[docx_en_pdf] ni Word ni WPS : export impossible"
exit 1
