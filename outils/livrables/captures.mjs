// =============================================================================
// Captures d'écran des interfaces (Playwright, Chromium headless) -> docs/captures/
//   node captures.mjs full         Superset (rôle Analyste), Grafana, MLflow, Airflow, Spark
//   node captures.mjs governance   OpenMetadata (table Silver + tags PII, lignage)
//   node captures.mjs grafana      Grafana seul (après au moins 5 min de fonctionnement)
// Identifiants lus dans ../../.env (jamais affichés ni écrits).
// Chaque capture vérifie que la page n'affiche ni erreur ni page de connexion.
// Responsable : Haitam SALAH-EDDINE (avec assistant)
// =============================================================================
import { chromium } from "playwright";
import { readFileSync, mkdirSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const RACINE = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const SORTIE = resolve(RACINE, "docs/captures");
mkdirSync(SORTIE, { recursive: true });
const ENV = Object.fromEntries(
  readFileSync(resolve(RACINE, ".env"), "utf-8").split(/\r?\n/)
    .filter((l) => l.includes("=") && !l.startsWith("#"))
    .map((l) => [l.slice(0, l.indexOf("=")), l.slice(l.indexOf("=") + 1)]));

const navigateur = await chromium.launch();
const erreurs = [];

async function capturer(nom, page, { pleinePage = false, interdit = [] } = {}) {
  const texte = await page.locator("body").innerText();
  for (const motif of [/Internal Server Error/i, /Traceback/i, /Something went wrong/i, ...interdit]) {
    if (motif.test(texte)) erreurs.push(`${nom} : la page contient « ${motif} »`);
  }
  await page.screenshot({ path: resolve(SORTIE, `${nom}.png`), fullPage: pleinePage });
  console.log(`[capture] ${nom}.png`);
}

async function nouvellePage(options = {}) {
  const ctx = await navigateur.newContext({ viewport: { width: 1600, height: 1000 }, deviceScaleFactor: 1, ...options });
  return ctx.newPage();
}

async function grafana() {
  // --- Grafana : tableau de bord temps réel (15 dernières minutes, mode kiosque) ---
  // Garde : les 3 sources (Kafka, streaming, simulateur) doivent être « up » sans interruption
  // depuis au moins 5 minutes, sinon les courbes seraient encore presque vides.
  const garde = await (await fetch("http://127.0.0.1:9090/api/v1/query?query=" + encodeURIComponent(
    '(count_over_time(up{job=~"kafka|spark-streaming|iot-simulator"}[5m]) >= 19) ' +
    'and (min_over_time(up{job=~"kafka|spark-streaming|iot-simulator"}[5m]) == 1)'))).json();
  const sources = garde.data.result.length;         // 20 relevés (toutes les 15 s), tous à 1
  if (sources < 3) erreurs.push(`grafana : ${sources}/3 sources « up » depuis 5 min (attendre avant la capture)`);
  // Fenêtre haute : Grafana ne dessine que les panneaux visibles (chargement paresseux),
  // une capture « pleine page » laisserait les dernières lignes vides.
  const p = await nouvellePage({ viewport: { width: 1600, height: 2200 } });
  await p.goto("http://127.0.0.1:3000/login");
  await p.fill("input[name=user]", "admin");
  await p.fill("input[name=password]", ENV.GRAFANA_ADMIN_PASSWORD);
  await p.click("button[type=submit]");
  await p.waitForURL((u) => !u.pathname.startsWith("/login"), { timeout: 30000 });
  await p.goto("http://127.0.0.1:3000/d/predimaint-supervision?orgId=1&from=now-15m&to=now&kiosk");
  await p.waitForLoadState("networkidle");
  await p.mouse.wheel(0, 3000);                       // force le rendu des panneaux du bas
  await p.waitForTimeout(3000);
  await p.mouse.wheel(0, -3000);
  await p.waitForLoadState("networkidle");
  await p.waitForTimeout(8000);
  const sansDonnees = await p.locator("text=No data").count();
  if (sansDonnees) erreurs.push(`grafana : ${sansDonnees} panneau(x) « No data »`);
  await capturer("grafana_supervision_temps_reel", p, { pleinePage: true, interdit: [/No data/, /Welcome to Grafana/] });
  // Aperçu pour le rapport (page A4) : lignes Kafka et streaming, plus les indicateurs des capteurs
  await p.screenshot({ path: resolve(SORTIE, "grafana_supervision_apercu.png"), clip: { x: 0, y: 0, width: 1600, height: 1240 } });
  console.log("[capture] grafana_supervision_apercu.png");
}

async function full() {
  // --- Superset : tableau de bord métier, connecté avec le rôle Analyste (lecture seule) ---
  let p = await nouvellePage();
  await p.goto("http://127.0.0.1:8088/login/");
  await p.fill("#username", "analyste");
  await p.fill("#password", ENV.SUPERSET_ANALYSTE_PASSWORD);
  await p.click("input[type=submit], button[type=submit]");
  await p.waitForLoadState("networkidle");
  await p.goto("http://127.0.0.1:8088/superset/dashboard/predimaint/?standalone=2");
  await p.waitForSelector(".dashboard-component-chart-holder", { timeout: 60000 });
  await p.waitForLoadState("networkidle");
  await p.waitForTimeout(8000);                       // rendu des graphiques
  const vides = await p.locator(".dashboard-component-chart-holder :text('No results')").count();
  if (vides) erreurs.push(`superset : ${vides} graphique(s) sans résultat`);
  await capturer("superset_dashboard_analyste", p, { pleinePage: true, interdit: [/Unexpected error/i, /Access is Denied/i] });

  await grafana();

  // --- MLflow : runs de l'expérience et modèle champion du registre ---
  p = await nouvellePage();
  await p.goto("http://127.0.0.1:5000/#/experiments/1");
  await p.waitForSelector("text=predimaint_panne_24h", { timeout: 30000 });
  await p.waitForTimeout(4000);
  await capturer("mlflow_experience_runs", p);
  await p.goto("http://127.0.0.1:5000/#/models/predimaint_panne_24h");
  // Fenêtre de présentation de la nouvelle interface du registre : on l'active (elle affiche les alias)
  // (attention : l'illustration de cette fenêtre contient elle-même le texte « @ Champion »)
  await p.getByRole("button", { name: "Try it now" }).click({ timeout: 15000 }).catch(() => {});
  await p.getByRole("dialog").waitFor({ state: "hidden", timeout: 15000 });
  await p.waitForSelector("text=Version 3", { timeout: 30000 });
  if (!/champion/.test(await p.locator("body").innerText())) erreurs.push("mlflow : alias champion absent");
  await p.waitForTimeout(2000);
  await capturer("mlflow_registre_champion", p);

  // --- Airflow : grille du DAG, dernière exécution ---
  p = await nouvellePage();
  await p.goto("http://127.0.0.1:8080/login/");
  await p.fill("#username", "admin");
  await p.fill("#password", ENV.AIRFLOW_ADMIN_PASSWORD);
  await p.click("input[type=submit], button[type=submit]");
  await p.waitForLoadState("networkidle");
  await p.goto("http://127.0.0.1:8080/dags/predimaint_pipeline/grid");
  await p.waitForSelector("text=predimaint_pipeline", { timeout: 30000 });
  await p.waitForTimeout(5000);
  await capturer("airflow_dag_grille", p, { interdit: [/Sign In/] });
  // Dernière exécution (API REST, même session) : le graphe affiche alors l'état de chaque tâche
  const runs = await (await p.request.get(
    "http://127.0.0.1:8080/api/v1/dags/predimaint_pipeline/dagRuns?order_by=-execution_date&limit=1")).json();
  const run = runs.dag_runs[0];
  if (run.state !== "success") erreurs.push(`airflow : dernière exécution ${run.dag_run_id} en état ${run.state}`);
  await p.goto(`http://127.0.0.1:8080/dags/predimaint_pipeline/grid?dag_run_id=${encodeURIComponent(run.dag_run_id)}&tab=graph`);
  await p.waitForTimeout(5000);
  await capturer("airflow_dag_graphe", p);

  // --- Spark : application streaming (onglet Structured Streaming) ---
  p = await nouvellePage();
  await p.goto("http://127.0.0.1:4040/StreamingQuery/");
  await p.waitForSelector("text=Active Streaming Queries", { timeout: 30000 });
  await capturer("spark_streaming_requetes", p, { pleinePage: true });
  await p.goto("http://127.0.0.1:4040/executors/");
  await p.waitForTimeout(3000);
  await capturer("spark_executors", p);
}

async function lignage(p, table, nom) {
  await p.goto(`http://127.0.0.1:8585/table/${table}/lineage`);
  await p.waitForSelector(".react-flow__node", { timeout: 60000 });
  await p.waitForTimeout(4000);
  // ferme le panneau de détail de l'entité sélectionnée (il masque la droite du graphe)
  const fermer = p.locator(".entity-summary-panel-container [data-testid='entity-panel-close-icon'], .ant-drawer-close, [aria-label='close']").first();
  if (await fermer.isVisible().catch(() => false)) await fermer.click();
  await p.waitForTimeout(1500);
  await capturer(nom, p);
  // version recadrée sur les nœuds du graphe (pour les diapositives et le rapport)
  const boites = await p.locator(".react-flow__node").evaluateAll((ns) => ns.map((n) => n.getBoundingClientRect().toJSON()));
  const x = Math.min(...boites.map((b) => b.left)) - 30, y = Math.min(...boites.map((b) => b.top)) - 30;
  const l = Math.max(...boites.map((b) => b.right)) + 30 - x, h = Math.max(...boites.map((b) => b.bottom)) + 30 - y;
  await p.screenshot({ path: resolve(SORTIE, `${nom}_zoom.png`), clip: { x, y, width: l, height: h } });
  console.log(`[capture] ${nom}_zoom.png`);
}

async function governance() {
  const p = await nouvellePage();
  await p.goto("http://127.0.0.1:8585/signin");
  await p.fill("#email", "admin@predimaint.local");
  await p.fill("#password", ENV.OPENMETADATA_ADMIN_PASSWORD);
  await p.click("button[type=submit]");
  await p.waitForURL((u) => !u.pathname.includes("signin"), { timeout: 30000 });
  // Table Silver des techniciens : colonnes et tags (PII.NonSensitive sur le hash, glossaire)
  await p.goto("http://127.0.0.1:8585/table/lakehouse_predimaint.default.silver.techniciens/schema");
  await p.waitForSelector("text=matricule_hash", { timeout: 60000 });
  await p.waitForTimeout(3000);
  await capturer("openmetadata_silver_techniciens_tags", p);
  // Source : colonnes personnelles taguées PII.Sensitive
  await p.goto("http://127.0.0.1:8585/table/maintenance_postgres.maintenance.public.techniciens/schema");
  await p.waitForSelector("text=email", { timeout: 60000 });
  await p.waitForTimeout(3000);
  await capturer("openmetadata_source_techniciens_pii", p);
  // Lignage : fenêtre plus large et panneau latéral fermé, pour voir toute la chaîne
  const pl = await nouvellePage({ viewport: { width: 2200, height: 900 }, deviceScaleFactor: 2 });
  await pl.goto("http://127.0.0.1:8585/signin");
  await pl.fill("#email", "admin@predimaint.local");
  await pl.fill("#password", ENV.OPENMETADATA_ADMIN_PASSWORD);
  await pl.click("button[type=submit]");
  await pl.waitForURL((u) => !u.pathname.includes("signin"), { timeout: 30000 });
  // silver.techniciens : source Postgres -> Bronze -> Silver -> Gold
  await lignage(pl, "lakehouse_predimaint.default.silver.techniciens", "openmetadata_lignage_techniciens");
  // gold.mesures_horaires : Bronze (historique et live) -> Silver -> Gold -> features ML
  await lignage(pl, "lakehouse_predimaint.default.gold.mesures_horaires", "openmetadata_lignage_capteurs");
  // Glossaire
  await p.goto("http://127.0.0.1:8585/glossary/PrediMaint");
  await p.waitForSelector("text=MTBF", { timeout: 60000 });
  await p.waitForTimeout(2000);
  await capturer("openmetadata_glossaire", p);
}

try {
  if (process.argv[2] === "governance") await governance();
  else if (process.argv[2] === "grafana") await grafana();
  else await full();
} catch (e) {
  erreurs.push(String(e).split("\n")[0]);
} finally {
  await navigateur.close();
}
if (erreurs.length) {
  console.log("PROBLÈMES :\n - " + erreurs.join("\n - "));
  process.exit(1);
}
console.log("RÉSULTAT : captures OK");
