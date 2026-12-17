// =============================================================================
// Responsable : Haitam SALAH-EDDINE (avec assistant)
// Imprime une page HTML en PDF avec Chromium (Playwright) : A4, numéro de page en pied de page.
//   node imprimer_pdf.mjs <entree.html> <sortie.pdf>
// Pas de LaTeX : la mise en page vient de rapport.css.
// =============================================================================
import { chromium } from "playwright";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const [entree, sortie] = process.argv.slice(2);
const navigateur = await chromium.launch();
const page = await navigateur.newPage();
await page.goto(pathToFileURL(resolve(entree)).href, { waitUntil: "load" });
await page.pdf({
  path: resolve(sortie),
  format: "A4",
  printBackground: true,
  preferCSSPageSize: true,
  displayHeaderFooter: true,
  headerTemplate: "<span></span>",
  // pied de page : « PrediMaint — rapport technique ... page / total »
  footerTemplate:
    '<div style="font-size:8pt;width:100%;padding:0 20mm;display:flex;justify-content:space-between;color:#666;font-family:Calibri,Arial">' +
    '<span>PrediMaint — rapport technique</span><span><span class="pageNumber"></span> / <span class="totalPages"></span></span></div>',
});
await navigateur.close();
console.log(`[pdf] ${sortie}`);
