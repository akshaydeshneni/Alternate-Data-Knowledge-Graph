// Build the project deck for Alternate-Data Knowledge Graph (semiconductors).
// Run: cd deck && node build_deck.js
const pptxgen = require("pptxgenjs");

const pres = new pptxgen();
pres.layout = "LAYOUT_WIDE"; // 13.3 x 7.5
pres.author = "Akshay Deshneni";
pres.title = "Alternate-Data Knowledge Graph for Semiconductors";

// ─────────────────────────────────────────────────────────────────────────────
// Palette — Midnight Executive
const C = {
  navy:    "0F1F3D",
  navyMid: "1E3A5F",
  slate:   "0F172A",
  muted:   "64748B",
  bg:      "FFFFFF",
  bgSoft:  "F1F5F9",
  card:    "F8FAFC",
  border:  "CBD5E1",
  teal:    "0D9488",
  tealLt:  "5EEAD4",
  amber:   "F59E0B",
  rose:    "EF476F",
  white:   "FFFFFF",
};

const FONT_HEAD = "Calibri";
const FONT_BODY = "Calibri";

// Slide dimensions for LAYOUT_WIDE
const W = 13.3, H = 7.5;

// ─────────────────────────────────────────────────────────────────────────────
// Helpers

function shadow() {
  return { type: "outer", color: "000000", blur: 8, offset: 2, angle: 90, opacity: 0.10 };
}

function lightSlide() {
  const s = pres.addSlide();
  s.background = { color: C.bg };
  return s;
}

function darkSlide() {
  const s = pres.addSlide();
  s.background = { color: C.navy };
  return s;
}

// Page header on light slides — title on the left, slide number on the right.
function header(slide, kicker, title, slideNum, total) {
  if (kicker) {
    slide.addText(kicker.toUpperCase(), {
      x: 0.6, y: 0.35, w: 9, h: 0.32,
      fontSize: 11, fontFace: FONT_HEAD, bold: true,
      color: C.teal, charSpacing: 4, margin: 0,
    });
  }
  slide.addText(title, {
    x: 0.6, y: 0.65, w: 12, h: 0.85,
    fontSize: 32, fontFace: FONT_HEAD, bold: true,
    color: C.slate, margin: 0,
  });
  if (slideNum) {
    slide.addText(`${slideNum} / ${total}`, {
      x: W - 1.4, y: 0.4, w: 0.8, h: 0.35,
      fontSize: 10, fontFace: FONT_BODY,
      color: C.muted, align: "right", margin: 0,
    });
  }
  // Subtle teal underline element under the kicker — small square only, not a full bar
  slide.addShape(pres.shapes.RECTANGLE, {
    x: 0.6, y: 1.55, w: 0.5, h: 0.04,
    fill: { color: C.teal }, line: { color: C.teal },
  });
}

// Numbered teal badge — the recurring visual motif.
function numberedBadge(slide, n, x, y, size = 0.55) {
  slide.addShape(pres.shapes.OVAL, {
    x, y, w: size, h: size,
    fill: { color: C.teal }, line: { color: C.teal },
  });
  slide.addText(String(n), {
    x, y, w: size, h: size,
    fontSize: 18, fontFace: FONT_HEAD, bold: true,
    color: C.white, align: "center", valign: "middle", margin: 0,
  });
}

// Card with subtle shadow.
function card(slide, x, y, w, h, fill = C.card) {
  slide.addShape(pres.shapes.RECTANGLE, {
    x, y, w, h,
    fill: { color: fill },
    line: { color: C.border, width: 0.5 },
    shadow: shadow(),
  });
}

// Page number footer for dark slides.
function darkFooter(slide, label) {
  slide.addText(label, {
    x: 0.6, y: H - 0.45, w: 12, h: 0.3,
    fontSize: 9, fontFace: FONT_BODY,
    color: C.tealLt, charSpacing: 3, margin: 0,
  });
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 1 — Title (dark)
{
  const s = darkSlide();

  // Decorative diagonal accent — three small teal dots top-right (motif preview)
  for (let i = 0; i < 3; i++) {
    s.addShape(pres.shapes.OVAL, {
      x: W - 1.4 + i * 0.35, y: 0.6, w: 0.18, h: 0.18,
      fill: { color: i === 2 ? C.amber : C.teal }, line: { color: "1E3A5F" },
    });
  }

  s.addText("PORTFOLIO PROJECT", {
    x: 0.8, y: 1.6, w: 11, h: 0.4,
    fontSize: 13, fontFace: FONT_HEAD, bold: true,
    color: C.tealLt, charSpacing: 6, margin: 0,
  });

  s.addText("Alternate-Data Knowledge Graph", {
    x: 0.8, y: 2.1, w: 11.7, h: 1.0,
    fontSize: 48, fontFace: FONT_HEAD, bold: true,
    color: C.white, margin: 0,
  });

  s.addText("for the Semiconductor Industry", {
    x: 0.8, y: 3.05, w: 11.7, h: 0.7,
    fontSize: 32, fontFace: FONT_HEAD,
    color: C.tealLt, margin: 0,
  });

  s.addShape(pres.shapes.RECTANGLE, {
    x: 0.8, y: 4.05, w: 0.6, h: 0.05,
    fill: { color: C.amber }, line: { color: C.amber },
  });

  s.addText(
    "FIBO-aligned ontology • Neo4j 5 + n10s • PySpark 3.5 + Neo4j Spark Connector • SHACL validation",
    {
      x: 0.8, y: 4.25, w: 11.7, h: 0.45,
      fontSize: 16, fontFace: FONT_BODY,
      color: C.white, margin: 0,
    }
  );

  s.addText("Open data → ontology → graph → industry insights", {
    x: 0.8, y: 4.7, w: 11.7, h: 0.4,
    fontSize: 14, fontFace: FONT_BODY, italic: true,
    color: C.muted, margin: 0,
  });

  // Author block bottom-left
  s.addText("Akshay Deshneni", {
    x: 0.8, y: 6.35, w: 6, h: 0.4,
    fontSize: 16, fontFace: FONT_HEAD, bold: true,
    color: C.white, margin: 0,
  });
  s.addText("github.com/akshaydeshneni/Alternate-Data-Knowledge-Graph", {
    x: 0.8, y: 6.75, w: 9, h: 0.35,
    fontSize: 11, fontFace: FONT_BODY,
    color: C.tealLt, margin: 0,
  });
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 2 — Glossary (acronyms expanded)
{
  const s = lightSlide();
  header(s, "Reference", "Key acronyms used in this deck", 2, 15);

  // Two columns of acronym -> expansion + brief role in the project.
  const acronyms = [
    // Identifiers
    { a: "LEI",   exp: "Legal Entity Identifier",                  why: "ISO 17442 — 20-char primary key for every legal entity in the graph" },
    { a: "CIK",   exp: "Central Index Key",                         why: "SEC's 10-digit issuer ID; used to filter EDGAR filings" },
    { a: "CUSIP", exp: "Committee on Uniform Securities Identification Procedures", why: "9-char US security ID; bridges Form 13F holdings to issuer LEI" },
    { a: "UEI",   exp: "Unique Entity Identifier",                 why: "US Federal recipient ID (replaced DUNS); links USAspending awards to LEI" },
    { a: "DUNS",  exp: "Data Universal Numbering System",          why: "Legacy 9-digit Dun & Bradstreet ID; older USAspending records" },
    { a: "ISIN",  exp: "International Securities Identification Number", why: "12-char global security ID (CUSIP + country code)" },
    { a: "NAICS", exp: "North American Industry Classification System", why: "Filters USAspending awards to 334413 / 333242 / 334412 (semis)" },
    { a: "SIC",   exp: "Standard Industrial Classification",        why: "Older industry code; SEC SIC 3674 = semiconductors" },
    // Organizations / standards
    { a: "GLEIF", exp: "Global Legal Entity Identifier Foundation", why: "Maintains the LEI registry; daily Level 1 + Level 2 golden-copy files" },
    { a: "FIBO",  exp: "Financial Industry Business Ontology",      why: "EDM Council's RDF/OWL ontology — the schema base for the graph" },
    { a: "EDGAR", exp: "Electronic Data Gathering, Analysis & Retrieval", why: "SEC's filings system (10-K / 10-Q / 8-K / Form 4 / 13F)" },
    { a: "GDELT", exp: "Global Database of Events, Language & Tone",       why: "Free real-time news + sentiment archive" },
    { a: "GKG",   exp: "Global Knowledge Graph (GDELT 2.0)",       why: "GDELT's 15-min entity + tone extraction feed" },
    { a: "SHACL", exp: "Shapes Constraint Language",                why: "W3C standard for graph data validation; used pre + post load" },
    { a: "CHIPS Act", exp: "Creating Helpful Incentives to Produce Semiconductors Act", why: "2022 US law funding domestic semi manufacturing" },
    // Industry segments
    { a: "IDM",   exp: "Integrated Device Manufacturer",           why: "Designs AND fabricates its own chips (e.g. Intel, Micron)" },
    { a: "OSAT",  exp: "Outsourced Semiconductor Assembly & Test", why: "Back-end packaging + test (e.g. ASE, Amkor)" },
    { a: "EDA",   exp: "Electronic Design Automation",              why: "Chip design software (Synopsys, Cadence)" },
    { a: "Foundry", exp: "Pure-play wafer manufacturer",            why: "Fabricates designs from fabless customers (TSMC, GlobalFoundries)" },
    // Tech
    { a: "n10s",  exp: "neosemantics",                              why: "Neo4j RDF + OWL + SHACL plugin (Neo4j Labs)" },
    { a: "POC",   exp: "Proof of Concept",                          why: "Scope of this project: end-to-end runnable, not production" },
  ];

  // 3 columns × 7 rows = 21 cells
  const cols = 3, rows = 7;
  const startX = 0.55, startY = 1.85, gap = 0.15;
  const cardW = (W - 2 * startX - (cols - 1) * gap) / cols;
  const cardH = 0.72;

  acronyms.forEach((item, i) => {
    if (i >= cols * rows) return;
    const col = i % cols, row = Math.floor(i / cols);
    const x = startX + col * (cardW + gap);
    const y = startY + row * (cardH + 0.04);
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: cardW, h: cardH,
      fill: { color: C.card }, line: { color: C.border, width: 0.5 },
    });
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: 0.06, h: cardH, fill: { color: C.teal }, line: { color: C.teal },
    });
    s.addText(item.a, {
      x: x + 0.18, y: y + 0.04, w: 1.05, h: 0.32,
      fontSize: 13, fontFace: FONT_HEAD, bold: true,
      color: C.navy, valign: "middle", margin: 0,
    });
    s.addText(item.exp, {
      x: x + 1.25, y: y + 0.04, w: cardW - 1.35, h: 0.32,
      fontSize: 11, fontFace: FONT_BODY,
      color: C.teal, italic: true, valign: "middle", margin: 0,
    });
    s.addText(item.why, {
      x: x + 0.18, y: y + 0.36, w: cardW - 0.3, h: 0.34,
      fontSize: 10, fontFace: FONT_BODY,
      color: C.muted, valign: "middle", margin: 0,
    });
  });

  s.addText(
    "Inline expansions are kept brief in later slides — refer here for the full term.",
    {
      x: 0.55, y: H - 0.45, w: 12.3, h: 0.3,
      fontSize: 10, fontFace: FONT_BODY, italic: true,
      color: C.muted, margin: 0,
    }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 3 — The problem
{
  const s = lightSlide();
  header(s, "Why this exists", "Buy-side firms run on knowledge graphs", 3, 15);

  // Left: narrative + bullets in ONE addText so spacing is uniform.
  s.addText(
    [
      { text: "Hedge funds connect identifiers (LEI, CUSIP, CIK, ticker, UEI) across dozens of data sources to ask questions traditional databases can't answer:", options: { color: C.slate, fontSize: 15, breakLine: true } },
      { text: " ", options: { fontSize: 8, breakLine: true } }, // small spacer
      { text: "How is supply-chain risk concentrated across our portfolio?", options: { bullet: { code: "25AA" }, color: C.slate, fontSize: 14, breakLine: true } },
      { text: "Which insiders are buying right before a capex turn?",        options: { bullet: { code: "25AA" }, color: C.slate, fontSize: 14, breakLine: true } },
      { text: "What's the 2-hop exposure to a regulatory shock?",            options: { bullet: { code: "25AA" }, color: C.slate, fontSize: 14, breakLine: true } },
      { text: "How do entities roll up to ultimate parent?",                  options: { bullet: { code: "25AA" }, color: C.slate, fontSize: 14 } },
    ],
    { x: 0.6, y: 1.85, w: 6.7, h: 3.5, fontFace: FONT_BODY, paraSpaceAfter: 8, valign: "top", margin: 0 }
  );

  // Quote-style closing under the bullets to balance the right column visually.
  s.addShape(pres.shapes.RECTANGLE, {
    x: 0.6, y: 5.85, w: 0.06, h: 1.4, fill: { color: C.amber }, line: { color: C.amber },
  });
  s.addText(
    "Each question requires joining 3-5 datasets via different identifiers. " +
    "A graph models that natively; a relational warehouse fights it.",
    {
      x: 0.85, y: 5.85, w: 6.4, h: 1.4,
      fontSize: 14, fontFace: FONT_BODY, italic: true,
      color: C.navy, valign: "middle", margin: 0,
    }
  );

  // Right column: three stat callouts
  const stats = [
    { v: "2,400+", l: "FIBO classes\n(financial ontology)" },
    { v: "2.7M",   l: "GLEIF LEIs\n(global entity registry)" },
    { v: "7",      l: "open datasets\nfused into one graph" },
  ];
  stats.forEach((s2, i) => {
    const x = 8.0, y = 1.85 + i * 1.65, w = 4.7, h = 1.45;
    card(s, x, y, w, h);
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: 0.08, h, fill: { color: C.teal }, line: { color: C.teal },
    });
    s.addText(s2.v, {
      x: x + 0.3, y: y + 0.2, w: w - 0.5, h: 0.7,
      fontSize: 36, fontFace: FONT_HEAD, bold: true,
      color: C.navy, margin: 0,
    });
    s.addText(s2.l, {
      x: x + 0.3, y: y + 0.85, w: w - 0.5, h: 0.55,
      fontSize: 12, fontFace: FONT_BODY,
      color: C.muted, margin: 0,
    });
  });
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 4 — Why semiconductors (with segment pie chart)
{
  const s = lightSlide();
  header(s, "Industry focus", "Why semiconductors?", 4, 15);

  s.addText(
    "Semis fit a graph particularly well — the supply chain is naturally segmented, " +
    "concentrated, and well-documented in public filings.",
    {
      x: 0.6, y: 1.85, w: 12, h: 0.6,
      fontSize: 15, fontFace: FONT_BODY,
      color: C.slate, margin: 0,
    }
  );

  // LEFT: 4 reasons in a vertical stack (narrower than before)
  const reasons = [
    { title: "Concentrated supply chain", body: "TSMC, Samsung, GlobalFoundries, Intel — clean to model, real risk to quantify." },
    { title: "Natural segmentation",      body: "Designer / Foundry / IDM / Equipment / OSAT / EDA tiers map cleanly to graph nodes." },
    { title: "CHIPS Act traceability",    body: "Federal contract awards via USAspending give a recent government-funding angle." },
    { title: "Dense SEC coverage",        body: "Major issuers file 10-K, 10-Q, 8-K, Form 4, and appear in 13F holdings." },
  ];
  reasons.forEach((r, i) => {
    const x = 0.6, y = 2.6 + i * 1.05, w = 7.0, h = 0.95;
    card(s, x, y, w, h);
    numberedBadge(s, i + 1, x + 0.2, y + 0.2, 0.55);
    s.addText(r.title, {
      x: x + 0.95, y: y + 0.12, w: w - 1.1, h: 0.36,
      fontSize: 14, fontFace: FONT_HEAD, bold: true,
      color: C.navy, margin: 0,
    });
    s.addText(r.body, {
      x: x + 0.95, y: y + 0.48, w: w - 1.1, h: 0.45,
      fontSize: 12, fontFace: FONT_BODY,
      color: C.slate, margin: 0,
    });
  });

  // RIGHT: pie chart of the curated universe by segment.
  s.addText("Universe by segment (~80 companies)", {
    x: 7.9, y: 2.6, w: 5.0, h: 0.4,
    fontSize: 14, fontFace: FONT_HEAD, bold: true,
    color: C.navy, margin: 0,
  });
  s.addChart(pres.charts.DOUGHNUT, [{
    name: "Segment",
    labels: ["Equipment", "Designer", "IDM", "Foundry", "OSAT", "Materials", "EDA"],
    values: [24, 22, 17, 7, 4, 3, 2],
  }], {
    x: 7.7, y: 2.95, w: 5.4, h: 4.0,
    chartColors: ["0D9488", "1E3A5F", "F59E0B", "5EEAD4", "EF476F", "94A3B8", "0F172A"],
    chartArea: { fill: { color: "FFFFFF" } },
    showLegend: true, legendPos: "r", legendFontSize: 10, legendColor: C.slate,
    showPercent: true,
    dataLabelColor: "FFFFFF", dataLabelFontSize: 10,
    holeSize: 55,
  });

  s.addText(
    "Every dataset filters against this universe before SHACL + Neo4j load.",
    {
      x: 0.6, y: H - 0.45, w: 12.3, h: 0.3,
      fontSize: 11, fontFace: FONT_BODY, italic: true,
      color: C.muted, margin: 0,
    }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 4 — Architecture
{
  const s = lightSlide();
  header(s, "Architecture", "End-to-end pipeline", 5, 15);

  // Pipeline boxes left-to-right
  const stages = [
    { t: "Download",     b: "scripts/\ndownload_*.sh" },
    { t: "Cleanse",      b: "PySpark\ningest_*.py"     },
    { t: "Resolve",      b: "lei_resolver\n(6-rung)"   },
    { t: "Filter",       b: "universe\nbroadcast join" },
    { t: "Validate",     b: "pyshacl\npre-load gate"   },
    { t: "Load",         b: "Neo4j Spark\nConnector"   },
    { t: "Validate",     b: "n10s.shacl.\nvalidate()"  },
  ];
  const startX = 0.4, startY = 2.3, boxW = 1.65, boxH = 1.6, gap = 0.13;
  stages.forEach((stg, i) => {
    const x = startX + i * (boxW + gap);
    card(s, x, startY, boxW, boxH);
    s.addShape(pres.shapes.RECTANGLE, {
      x, y: startY, w: boxW, h: 0.06, fill: { color: C.teal }, line: { color: C.teal },
    });
    s.addText(stg.t, {
      x, y: startY + 0.2, w: boxW, h: 0.4,
      fontSize: 14, fontFace: FONT_HEAD, bold: true,
      color: C.navy, align: "center", margin: 0,
    });
    s.addText(stg.b, {
      x: x + 0.05, y: startY + 0.65, w: boxW - 0.1, h: 0.85,
      fontSize: 11, fontFace: FONT_BODY,
      color: C.muted, align: "center", margin: 0,
    });
    if (i < stages.length - 1) {
      const ax = x + boxW + 0.005, ay = startY + boxH / 2;
      s.addShape(pres.shapes.LINE, {
        x: ax, y: ay, w: gap - 0.01, h: 0,
        line: { color: C.teal, width: 2, endArrowType: "triangle" },
      });
    }
  });

  // Storage band below
  const yStore = 4.4;
  s.addShape(pres.shapes.RECTANGLE, {
    x: 0.4, y: yStore, w: 12.5, h: 0.7,
    fill: { color: C.bgSoft }, line: { color: C.border, width: 0.5 },
  });
  s.addText(
    [
      { text: "data/raw/  ",      options: { bold: true, color: C.navy } },
      { text: "→ ",                options: { color: C.muted } },
      { text: "data/staged/  ",   options: { bold: true, color: C.navy } },
      { text: "→ ",                options: { color: C.muted } },
      { text: "data/staged/lookups/  ",  options: { bold: true, color: C.navy } },
      { text: "→ ",                options: { color: C.muted } },
      { text: "Neo4j 5 + n10s + apoc  ", options: { bold: true, color: C.teal } },
      { text: "(SHACL-clean property graph)", options: { italic: true, color: C.muted } },
    ],
    { x: 0.4, y: yStore + 0.02, w: 12.5, h: 0.66, fontSize: 12, fontFace: FONT_BODY, align: "center", valign: "middle", margin: 0 }
  );

  // Two key callouts at bottom
  const callouts = [
    {
      title: "Ten orchestrated steps",
      body: "lookups → gleif-lookup → universe → gleif → edgar → form4 → form13f → gdelt → usaspending → opensupplyhub",
    },
    {
      title: "SHACL twice",
      body: "pyshacl pre-load (per-row) + n10s.validation.shacl.validate() post-load (graph-resident invariants)",
    },
  ];
  callouts.forEach((c, i) => {
    const x = 0.4 + i * 6.4, y = 5.4, w = 6.05, h = 1.55;
    card(s, x, y, w, h);
    numberedBadge(s, i + 1, x + 0.3, y + 0.3);
    s.addText(c.title, {
      x: x + 1.05, y: y + 0.3, w: w - 1.3, h: 0.45,
      fontSize: 15, fontFace: FONT_HEAD, bold: true,
      color: C.navy, margin: 0,
    });
    s.addText(c.body, {
      x: x + 1.05, y: y + 0.8, w: w - 1.3, h: 0.7,
      fontSize: 12, fontFace: FONT_BODY,
      color: C.slate, margin: 0,
    });
  });
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 6 — Graph schema visualization (the actual KG picture)
{
  const s = lightSlide();
  header(s, "Graph schema", "Nodes and edges in the loaded graph", 6, 15);

  // Center: SemiconductorCompany hub
  const cx = 6.65, cy = 4.5;
  const hubR = 0.95;

  // Helper: draw a node oval with title + subtitle text
  function gNode(label, sublabel, x, y, w, h, color) {
    s.addShape(pres.shapes.OVAL, {
      x: x - w / 2, y: y - h / 2, w, h,
      fill: { color }, line: { color, width: 1 },
      shadow: shadow(),
    });
    s.addText(label, {
      x: x - w / 2, y: y - h / 2 + (sublabel ? 0.05 : (h - 0.4) / 2),
      w, h: sublabel ? 0.35 : 0.4,
      fontSize: 11, fontFace: FONT_HEAD, bold: true,
      color: C.white, align: "center", valign: "middle", margin: 0,
    });
    if (sublabel) {
      s.addText(sublabel, {
        x: x - w / 2, y: y - h / 2 + 0.4, w, h: h - 0.45,
        fontSize: 9, fontFace: FONT_BODY,
        color: "E2E8F0", align: "center", valign: "middle", margin: 0,
      });
    }
  }

  // Helper: edge with a label near the midpoint
  function gEdge(x1, y1, x2, y2, label, labelOffset = 0) {
    s.addShape(pres.shapes.LINE, {
      x: x1, y: y1, w: x2 - x1, h: y2 - y1,
      line: { color: C.muted, width: 1.2, endArrowType: "triangle" },
    });
    if (label) {
      const mx = (x1 + x2) / 2, my = (y1 + y2) / 2 + labelOffset;
      s.addText(label, {
        x: mx - 0.7, y: my - 0.13, w: 1.4, h: 0.26,
        fontSize: 9, fontFace: "Consolas",
        color: C.teal, bold: true, align: "center", valign: "middle",
        fill: { color: C.bg }, margin: 0,
      });
    }
  }

  // Center hub
  gNode(":SemiconductorCompany", "(LegalEntity subclass)", cx, cy, 2.6, 1.0, C.navy);

  // Satellite positions arranged around the hub. Edge labels are biased TOWARD the hub
  // (away from the satellite oval) so they don't get clipped by the node.
  const satellites = [
    { lbl: ":Filing", sub: "10-K / 10-Q / 8-K", x: cx,        y: 1.95, w: 2.2, h: 0.85, color: C.teal,    edge: ":FILED_BY",    edgeOffset: 0.35 },
    { lbl: ":InsiderTransaction", sub: "Form 4 line", x: 11.4, y: 2.3,  w: 2.1, h: 0.85, color: C.teal,    edge: ":OF_ISSUER",   edgeOffset: 0.18 },
    { lbl: ":Holding",         sub: "13F position",   x: 12.2, y: 4.5,  w: 2.0, h: 0.85, color: C.teal,    edge: ":HOLDS",       edgeOffset: 0 },
    { lbl: ":SentimentSignal", sub: "GDELT daily tone", x: 11.0, y: 6.25, w: 2.3, h: 0.85, color: C.teal,    edge: ":ABOUT",       edgeOffset: -0.18 },
    { lbl: ":ContractAward",   sub: "USAspending NAICS", x: cx,  y: 6.4,  w: 2.4, h: 0.85, color: C.teal,    edge: ":AWARDED_TO", edgeOffset: -0.4 },
    { lbl: ":Facility",        sub: "OpenSupplyHub", x: 2.3, y: 6.25,    w: 2.0, h: 0.85, color: C.teal,    edge: ":OPERATES",    edgeOffset: -0.18 },
    { lbl: ":LegalEntity",     sub: "GLEIF parent",  x: 1.4, y: 4.3,    w: 2.1, h: 0.85, color: C.navyMid, edge: ":HAS_PARENT",  edgeOffset: 0 },
    { lbl: ":Party",           sub: "Insider person", x: 1.9, y: 2.3,  w: 2.0, h: 0.85, color: C.amber,   edge: ":BY_INSIDER",  edgeOffset: 0.18 },
  ];

  // Draw edges first (so nodes overlay them at the endpoints).
  satellites.forEach(sat => {
    // Endpoint shrinkage so the arrow doesn't pierce the oval.
    const dx = sat.x - cx, dy = sat.y - cy;
    const dist = Math.sqrt(dx * dx + dy * dy);
    const ux = dx / dist, uy = dy / dist;
    const x1 = cx + ux * (hubR + 0.3);
    const y1 = cy + uy * (hubR + 0.2);
    const x2 = sat.x - ux * (sat.w / 2);
    const y2 = sat.y - uy * (sat.h / 2);
    gEdge(x1, y1, x2, y2, sat.edge, sat.edgeOffset || 0);
  });

  // Now draw the satellite nodes
  satellites.forEach(sat => gNode(sat.lbl, sat.sub, sat.x, sat.y, sat.w, sat.h, sat.color));

  // Self-loop hint for HAS_PARENT recursion (placed in clear space)
  s.addText("[:HAS_PARENT*1..3]", {
    x: 0.6, y: 5.05, w: 2.6, h: 0.3,
    fontSize: 9, fontFace: "Consolas",
    color: C.muted, align: "center", italic: true, margin: 0,
  });

  // Bottom legend - put on its own bar so nothing overlaps it
  const legendY = H - 0.4;
  s.addShape(pres.shapes.RECTANGLE, {
    x: 0, y: legendY - 0.05, w: W, h: 0.4,
    fill: { color: C.bg }, line: { color: C.bg },
  });
  const legend = [
    { c: C.navy,    t: "Hub (universe issuer)" },
    { c: C.teal,    t: "Alternate-data nodes" },
    { c: C.navyMid, t: ":LegalEntity (non-universe)" },
    { c: C.amber,   t: ":Party (individual / insider)" },
  ];
  legend.forEach((lg, i) => {
    const x = 0.6 + i * 3.1;
    s.addShape(pres.shapes.OVAL, {
      x, y: legendY + 0.04, w: 0.18, h: 0.18,
      fill: { color: lg.c }, line: { color: lg.c },
    });
    s.addText(lg.t, {
      x: x + 0.25, y: legendY, w: 2.8, h: 0.3,
      fontSize: 10, fontFace: FONT_BODY,
      color: C.slate, valign: "middle", margin: 0,
    });
  });
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 7 — Tech stack
{
  const s = lightSlide();
  header(s, "Tech stack", "Versioned, pinned, reproducible", 7, 15);

  const rows = [
    ["Graph DB",      "Neo4j Community 5.20",                   "Property graph + Cypher engine"],
    ["RDF toolkit",   "neosemantics (n10s) 5.x",                "Imports FIBO ontology, runs SHACL"],
    ["APOC",          "apoc 5.x",                               "Required by n10s + apoc.periodic.iterate"],
    ["Compute",       "Apache Spark 3.5.1 (Bitnami, Scala 2.12)","PySpark pipeline runtime"],
    ["Connector",     "neo4j-connector-apache-spark_2.12:5.3.2","Batched MERGE node + relationship writes"],
    ["XML reader",    "spark-xml_2.12:0.18.0",                  "Form 4 + Form 13F XBRL parsing"],
    ["RDF / SHACL",   "rdflib 7.x · pyshacl 0.26+",             "Pre-load constraint validation"],
    ["Ontology base", "FIBO 2025-Q4 Production",                "11-module subset cached locally"],
    ["Notebook UI",   "jupyter/pyspark-notebook 3.5.1",         "Demo notebook, jars pre-installed"],
    ["Driver",        "Python 3.10 / 3.11",                     "All pipelines + orchestrator"],
    ["Helpers",       "rapidfuzz · pandas · pyarrow",           "Fuzzy match, pandas_udf, lookup builders"],
    ["Container",     "Docker Compose 2.x",                     "Neo4j + Spark master/worker + Jupyter"],
  ];

  // Manual table for tighter visual control.
  const colX = [0.6, 3.0, 6.5];
  const colW = [2.4, 3.5, 6.4];
  const rowH = 0.38;
  const startY = 1.95;

  // Header row
  s.addShape(pres.shapes.RECTANGLE, {
    x: 0.6, y: startY, w: 12.3, h: rowH,
    fill: { color: C.navy }, line: { color: C.navy },
  });
  ["Layer", "Component", "Role"].forEach((t, i) => {
    s.addText(t.toUpperCase(), {
      x: colX[i] + 0.12, y: startY, w: colW[i] - 0.24, h: rowH,
      fontSize: 11, fontFace: FONT_HEAD, bold: true,
      color: C.white, valign: "middle", charSpacing: 3, margin: 0,
    });
  });

  rows.forEach((r, i) => {
    const y = startY + (i + 1) * rowH;
    if (i % 2 === 0) {
      s.addShape(pres.shapes.RECTANGLE, {
        x: 0.6, y, w: 12.3, h: rowH,
        fill: { color: C.card }, line: { color: C.card },
      });
    }
    [r[0], r[1], r[2]].forEach((cell, j) => {
      s.addText(cell, {
        x: colX[j] + 0.12, y, w: colW[j] - 0.24, h: rowH,
        fontSize: 11.5, fontFace: FONT_BODY,
        bold: j === 0,
        color: j === 1 ? C.teal : (j === 0 ? C.navy : C.slate),
        valign: "middle", margin: 0,
      });
    });
  });

  s.addText(
    "Pinning matters: Spark 3.5 ships Scala 2.12 — connector + spark-xml jars must match.",
    {
      x: 0.6, y: H - 0.55, w: 12.3, h: 0.3,
      fontSize: 11, fontFace: FONT_BODY, italic: true,
      color: C.muted, margin: 0,
    }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 8 — Datasets (left: cards, right: post-filter volume bar chart)
{
  const s = lightSlide();
  header(s, "Datasets", "Seven open sources, fused via LEI", 8, 15);

  // LEFT: compact 1-row cards (7 datasets in two stacked columns)
  const ds = [
    { n: "GLEIF L1 + L2",   v: "~2.7M LEIs / ~2.5M edges",  d: "Entity backbone + parent rollups (daily)" },
    { n: "SEC EDGAR",        v: "10-K / 10-Q / 8-K",         d: "Quarterly filing index per universe issuer" },
    { n: "SEC Form 4",       v: "Insider transactions",      d: "XBRL: code, shares, acquired/disposed, price" },
    { n: "SEC Form 13F-HR",  v: "Institutional holdings",    d: "Positions per quarter (CUSIP→issuer LEI)" },
    { n: "GDELT GKG 2.0",    v: "News + sentiment",          d: "Article-level tone, aggregated daily per entity" },
    { n: "USAspending",      v: "CHIPS Act awards",          d: "Federal contracts in semi NAICS codes" },
    { n: "OpenSupplyHub",    v: "Production facilities",     d: "Hub-country sites (TW, KR, JP, US, ...)" },
  ];

  const cardW = 6.25, cardH = 0.66;
  ds.forEach((d, i) => {
    const x = 0.55, y = 1.95 + i * (cardH + 0.06);
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: cardW, h: cardH,
      fill: { color: C.card }, line: { color: C.border, width: 0.5 },
    });
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: 0.06, h: cardH, fill: { color: C.teal }, line: { color: C.teal },
    });
    s.addText(d.n, {
      x: x + 0.18, y: y + 0.04, w: 2.0, h: 0.3,
      fontSize: 12, fontFace: FONT_HEAD, bold: true,
      color: C.navy, valign: "middle", margin: 0,
    });
    s.addText(d.v, {
      x: x + 2.2, y: y + 0.04, w: 4.0, h: 0.3,
      fontSize: 11, fontFace: FONT_BODY, bold: true,
      color: C.amber, valign: "middle", margin: 0,
    });
    s.addText(d.d, {
      x: x + 0.18, y: y + 0.34, w: cardW - 0.3, h: 0.3,
      fontSize: 10.5, fontFace: FONT_BODY,
      color: C.muted, valign: "middle", margin: 0,
    });
  });

  // RIGHT: bar chart of approximate graph-rows landed per dataset (POC scale).
  s.addText("Approx. graph rows landed (POC scale, log)", {
    x: 7.05, y: 1.95, w: 5.8, h: 0.4,
    fontSize: 13, fontFace: FONT_HEAD, bold: true,
    color: C.navy, margin: 0,
  });
  // Display log10 of approximate counts so the small ones stay visible alongside GDELT.
  const counts = {
    "GLEIF (entities + edges)":   1100,
    "EDGAR filings (24mo)":        5000,
    "Form 4 transactions":         7500,
    "13F holdings (1 quarter)":    75000,
    "GDELT articles (30d)":        150000,
    "Sentiment signals":           25000,
    "CHIPS contract awards":        10000,
    "Facilities":                  3000,
  };
  const labels = Object.keys(counts);
  const values = labels.map(k => Math.log10(counts[k]));

  s.addChart(pres.charts.BAR, [{
    name: "log10(rows)",
    labels,
    values,
  }], {
    x: 6.95, y: 2.4, w: 6.0, h: 4.8,
    barDir: "bar",
    chartColors: ["0D9488"],
    chartArea: { fill: { color: "FFFFFF" } },
    catAxisLabelColor: C.slate,
    catAxisLabelFontSize: 10,
    valAxisLabelColor: C.muted,
    valAxisLabelFontSize: 9,
    valGridLine: { color: "E2E8F0", size: 0.5 },
    catGridLine: { style: "none" },
    showValue: true,
    dataLabelPosition: "outEnd",
    dataLabelColor: C.muted,
    dataLabelFontSize: 9,
    dataLabelFormatCode: "0.0",
    showLegend: false,
    valAxisMinVal: 0,
    valAxisMaxVal: 6.5,
  });

  s.addText(
    "Universe filter applied before SHACL + Neo4j load — all upstream raw volumes shrink to a graph that fits on a laptop.",
    {
      x: 0.55, y: H - 0.42, w: 12.3, h: 0.3,
      fontSize: 11, fontFace: FONT_BODY, italic: true,
      color: C.muted, margin: 0,
    }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 7 — Ontology
{
  const s = lightSlide();
  header(s, "Ontology design", "FIBO 2025-Q4 + altdata extension", 9, 15);

  // Left: FIBO panel
  const lx = 0.6, ly = 1.95, lw = 5.95, lh = 5.0;
  card(s, lx, ly, lw, lh);
  s.addShape(pres.shapes.RECTANGLE, {
    x: lx, y: ly, w: lw, h: 0.55, fill: { color: C.navy }, line: { color: C.navy },
  });
  s.addText("FIBO 2025-Q4 Production (11 modules)", {
    x: lx + 0.25, y: ly, w: lw - 0.5, h: 0.55,
    fontSize: 15, fontFace: FONT_HEAD, bold: true,
    color: C.white, valign: "middle", margin: 0,
  });
  const fibo = [
    "fibo-be-le-lp — LegalPersons (root)",
    "fibo-be-le-lei — LEIEntities",
    "fibo-be-le-fbo — FormalBusinessOrganizations",
    "fibo-be-corp-corp — Corporations",
    "fibo-fbc-fct-fse — FinancialServicesEntities",
    "fibo-fbc-fct-ra — RegulatoryAgencies",
    "fibo-sec-eq-eq — Equities",
    "fibo-sec-dbt-bnd — Bonds",
    "fibo-fnd-org-fm — FormalOrganizations",
    "fibo-fnd-pty-pty — Parties",
    "fibo-fnd-rel-rel — Relations",
  ];
  s.addText(
    fibo.map((b, i) => ({
      text: b,
      options: { bullet: { code: "25AA" }, breakLine: i < fibo.length - 1, color: C.slate, fontSize: 13 },
    })),
    { x: lx + 0.3, y: ly + 0.55, w: lw - 0.5, h: lh - 0.6, fontFace: FONT_BODY, paraSpaceAfter: 8, valign: "top", margin: 0 }
  );

  // Right: altdata panel
  const rx = 6.75, ry = 1.95, rw = 5.95, rh = 5.0;
  card(s, rx, ry, rw, rh);
  s.addShape(pres.shapes.RECTANGLE, {
    x: rx, y: ry, w: rw, h: 0.55, fill: { color: C.teal }, line: { color: C.teal },
  });
  s.addText("altdata.ttl — project extension", {
    x: rx + 0.25, y: ry, w: rw - 0.5, h: 0.55,
    fontSize: 15, fontFace: FONT_HEAD, bold: true,
    color: C.white, valign: "middle", margin: 0,
  });
  const alt = [
    "altdata:SemiconductorCompany (segment / subsegment)",
    "altdata:Filing → AnnualReport / QuarterlyReport / CurrentReport",
    "altdata:InsiderFiling, altdata:HoldingsFiling",
    "altdata:InsiderTransaction (code, shares, A/D)",
    "altdata:Holding (asOf, shares, marketValue)",
    "altdata:NewsArticle (source, publishedAt)",
    "altdata:Signal → SentimentSignal (tone)",
    "altdata:ContractAward (NAICS, totalObligated)",
    "altdata:Facility (osId, country, lat, lon)",
  ];
  s.addText(
    alt.map((b, i) => ({
      text: b,
      options: { bullet: { code: "25AA" }, breakLine: i < alt.length - 1, color: C.slate, fontSize: 13 },
    })),
    { x: rx + 0.3, y: ry + 0.55, w: rw - 0.5, h: rh - 0.6, fontFace: FONT_BODY, paraSpaceAfter: 8, valign: "top", margin: 0 }
  );

  s.addText(
    "Loaded into Neo4j via n10s.onto.import.fetch — SHACL shapes loaded via n10s.validation.shacl.import.fetch.",
    {
      x: 0.6, y: H - 0.4, w: 12.3, h: 0.3,
      fontSize: 11, fontFace: FONT_BODY, italic: true,
      color: C.muted, margin: 0,
    }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 8 — Entity resolution
{
  const s = lightSlide();
  header(s, "Entity resolution", "Six-rung LEI fallback chain", 10, 15);

  const rungs = [
    { t: "Direct LEI",          c: "1.00", d: "ISO 17442 regex check, mint https://lei.info/<LEI>" },
    { t: "CIK → LEI",            c: "0.99", d: "Join on data/staged/lookups/cik_to_lei.parquet" },
    { t: "Ticker → CIK → LEI",   c: "0.97", d: "Via SEC company_tickers.json + cik_to_lei lookup" },
    { t: "UEI / DUNS → LEI",     c: "0.95", d: "GLEIF UEI/DUNS mapping (USAspending recipients)" },
    { t: "Fuzzy name (rapidfuzz)", c: "≥ 0.92", d: "token_set_ratio against GLEIF L1, country-blocked" },
    { t: "Unresolved bucket",    c: "—",    d: "Deterministic SHA-1 IRI under altdata:unresolved/" },
  ];

  rungs.forEach((r, i) => {
    const y = 1.95 + i * 0.85;
    // Number badge
    numberedBadge(s, i + 1, 0.6, y, 0.55);
    // Card
    card(s, 1.4, y - 0.05, 11.4, 0.75);
    s.addText(r.t, {
      x: 1.6, y: y - 0.02, w: 5.0, h: 0.7,
      fontSize: 14, fontFace: FONT_HEAD, bold: true,
      color: C.navy, valign: "middle", margin: 0,
    });
    s.addText(r.d, {
      x: 6.7, y: y - 0.02, w: 4.5, h: 0.7,
      fontSize: 12, fontFace: FONT_BODY,
      color: C.slate, valign: "middle", margin: 0,
    });
    s.addText(r.c, {
      x: 11.3, y: y - 0.02, w: 1.4, h: 0.7,
      fontSize: 14, fontFace: FONT_HEAD, bold: true,
      color: C.amber, align: "right", valign: "middle", margin: 0,
    });
  });

  s.addText("CONFIDENCE", {
    x: 11.3, y: 1.65, w: 1.4, h: 0.25,
    fontSize: 9, fontFace: FONT_HEAD, bold: true,
    color: C.muted, align: "right", charSpacing: 3, margin: 0,
  });

  s.addText(
    "Spark-side, before Neo4j load — resolution_method + resolution_confidence persisted as node properties for analyst filtering.",
    {
      x: 0.6, y: H - 0.4, w: 12.3, h: 0.3,
      fontSize: 11, fontFace: FONT_BODY, italic: true,
      color: C.muted, margin: 0,
    }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 9 — SHACL two-layer
{
  const s = lightSlide();
  header(s, "Validation", "SHACL twice — pre-load and post-load", 11, 15);

  // Left: pre-load
  const lx = 0.6, ly = 1.95, lw = 5.95, lh = 4.6;
  card(s, lx, ly, lw, lh);
  s.addShape(pres.shapes.RECTANGLE, {
    x: lx, y: ly, w: lw, h: 0.6, fill: { color: C.teal }, line: { color: C.teal },
  });
  s.addText("Pre-load — pyshacl in Spark", {
    x: lx + 0.25, y: ly, w: lw - 0.5, h: 0.6,
    fontSize: 16, fontFace: FONT_HEAD, bold: true,
    color: C.white, valign: "middle", margin: 0,
  });

  const pre = [
    "Spark DataFrame chunked at 5,000 rows",
    "rdflib graph built per chunk via rdf_emit",
    "pyshacl.validate(inference='rdfs', advanced=True)",
    "Failing focusNode URIs split valid / rejected",
    "Rejects → data/rejected/<dataset>/<run>/",
    "Job fails if rejection rate > threshold (default 1%)",
  ];
  s.addText(
    pre.map((b, i) => ({
      text: b, options: { bullet: { code: "25AA" }, breakLine: i < pre.length - 1, color: C.slate, fontSize: 14 },
    })),
    { x: lx + 0.3, y: ly + 0.65, w: lw - 0.5, h: lh - 0.75, fontFace: FONT_BODY, paraSpaceAfter: 10, valign: "top", margin: 0 }
  );

  // Right: post-load
  const rx = 6.75, ry = 1.95, rw = 5.95, rh = 4.6;
  card(s, rx, ry, rw, rh);
  s.addShape(pres.shapes.RECTANGLE, {
    x: rx, y: ry, w: rw, h: 0.6, fill: { color: C.navy }, line: { color: C.navy },
  });
  s.addText("Post-load — n10s in Neo4j", {
    x: rx + 0.25, y: ry, w: rw - 0.5, h: 0.6,
    fontSize: 16, fontFace: FONT_HEAD, bold: true,
    color: C.white, valign: "middle", margin: 0,
  });
  const post = [
    "CALL n10s.validation.shacl.validate()",
    "Catches graph-resident invariants — e.g. \"every Filing must point at an existing LegalEntity\"",
    "Runs after every dataset load",
    "Non-empty Violation rows fail the orchestrator step",
    "CI smoke asserts empty violations on the sample fixture",
  ];
  s.addText(
    post.map((b, i) => ({
      text: b, options: { bullet: { code: "25AA" }, breakLine: i < post.length - 1, color: C.slate, fontSize: 14 },
    })),
    { x: rx + 0.3, y: ry + 0.65, w: rw - 0.5, h: rh - 0.75, fontFace: FONT_BODY, paraSpaceAfter: 10, valign: "top", margin: 0 }
  );

  // Bottom synthesis
  s.addShape(pres.shapes.RECTANGLE, {
    x: 0.6, y: 6.7, w: 12.1, h: 0.6,
    fill: { color: C.bgSoft }, line: { color: C.border, width: 0.5 },
  });
  s.addText(
    "Different bug classes — pre-load catches per-row issues cheaply; post-load catches cross-row invariants once joins exist.",
    {
      x: 0.7, y: 6.7, w: 11.9, h: 0.6,
      fontSize: 12, fontFace: FONT_BODY, italic: true,
      color: C.slate, valign: "middle", margin: 0,
    }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 10 — Demo: industry insights
{
  const s = lightSlide();
  header(s, "Demo", "Eight industry-insight queries", 12, 15);

  const queries = [
    { n: 1, title: "Foundry concentration risk",        body: "Designers dependent > 50% on a single foundry, via 2-hop SUPPLIES_TO/OPERATES." },
    { n: 2, title: "Capex-cycle leading indicator",     body: "Insider buying clusters at equipment makers + corroborating sentiment shift." },
    { n: 3, title: "13F rotation into vs. out of semis", body: "Quarter-over-quarter net dollar flow per holder, ≥ 25% position changes." },
    { n: 4, title: "CHIPS Act award beneficiaries",      body: "Contract dollars in NAICS 334413 / 333242, rolled up to ultimate parent via GLEIF L2." },
    { n: 5, title: "8-K-driven sentiment shocks",        body: "Pre/post tone delta around CurrentReport.filedDate ± 7 days." },
    { n: 6, title: "Taiwan supply-chain exposure",       body: "Buyers reachable from a Taiwan-based facility via 1–2 hops." },
    { n: 7, title: "Equipment-supplier dependency map",  body: "Which equipment makers feed which fabs, ranked by shared facilities." },
    { n: 8, title: "Composite buy-signal leaderboard",   body: "Net A shares + 30-day average tone — the headline result." },
  ];

  // 2 columns × 4 rows
  const cardW = 6.05, cardH = 1.25, gap = 0.15;
  queries.forEach((q, i) => {
    const col = i % 2, row = Math.floor(i / 2);
    const x = 0.5 + col * (cardW + gap);
    const y = 1.95 + row * (cardH + gap);
    card(s, x, y, cardW, cardH);
    numberedBadge(s, q.n, x + 0.25, y + 0.3, 0.55);
    s.addText(q.title, {
      x: x + 1.0, y: y + 0.2, w: cardW - 1.1, h: 0.4,
      fontSize: 13.5, fontFace: FONT_HEAD, bold: true,
      color: C.navy, margin: 0,
    });
    s.addText(q.body, {
      x: x + 1.0, y: y + 0.6, w: cardW - 1.1, h: 0.6,
      fontSize: 11.5, fontFace: FONT_BODY,
      color: C.slate, margin: 0,
    });
  });
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 11 — Sample Cypher
{
  const s = lightSlide();
  header(s, "Demo Cypher (Q4)", "CHIPS Act beneficiaries with parent rollup", 13, 15);

  const code =
`MATCH (c:ContractAward)-[:AWARDED_TO]->(recipient:LegalEntity)
WHERE c.naics IN ['334413','333242','334412']
  AND c.periodOfPerformanceStart >= date('2024-01-01')
OPTIONAL MATCH (recipient)-[:HAS_PARENT*1..3]->(ultimate:LegalEntity)
WITH coalesce(ultimate, recipient) AS company,
     sum(c.totalObligated) AS totalAwards,
     count(c)             AS awardCount
WHERE company:SemiconductorCompany
RETURN company.legalName, company.segment, company.subsegment,
       totalAwards, awardCount
ORDER BY totalAwards DESC LIMIT 25;`;

  // Code card — vertically centered so any rendering padding sits evenly above and below
  card(s, 0.6, 1.95, 12.1, 3.85, C.slate);
  s.addText(code, {
    x: 0.85, y: 1.95, w: 11.6, h: 3.85,
    fontSize: 16, fontFace: "Consolas",
    color: C.tealLt, valign: "middle", paraSpaceAfter: 0, margin: 0,
  });

  // 3 callout chips below — moved up to follow the shorter code box
  const tags = [
    { t: "Universe filter",        d: "company:SemiconductorCompany" },
    { t: "GLEIF L2 parent rollup", d: "[:HAS_PARENT*1..3]" },
    { t: "NAICS scope",             d: "Semi devices + machinery + PCB" },
  ];
  tags.forEach((tg, i) => {
    const x = 0.6 + i * 4.2, y = 6.15, w = 4.05, h = 1.05;
    card(s, x, y, w, h);
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: 0.08, h, fill: { color: C.amber }, line: { color: C.amber },
    });
    s.addText(tg.t, {
      x: x + 0.25, y: y + 0.2, w: w - 0.4, h: 0.4,
      fontSize: 13, fontFace: FONT_HEAD, bold: true,
      color: C.navy, margin: 0,
    });
    s.addText(tg.d, {
      x: x + 0.25, y: y + 0.6, w: w - 0.4, h: 0.4,
      fontSize: 12, fontFace: "Consolas",
      color: C.muted, margin: 0,
    });
  });
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 12 — How to run
{
  const s = lightSlide();
  header(s, "How to run", "One command, end-to-end", 14, 15);

  // Big code block — the bootstrap command
  card(s, 0.6, 1.95, 12.1, 1.9, C.slate);
  s.addText(
    [
      { text: "$ ", options: { color: C.tealLt, fontFace: "Consolas", fontSize: 16 } },
      { text: "cp .env.example .env && $EDITOR .env", options: { color: C.white, fontFace: "Consolas", fontSize: 16, breakLine: true } },
      { text: "  ", options: { fontSize: 8, breakLine: true } },
      { text: "$ ", options: { color: C.tealLt, fontFace: "Consolas", fontSize: 16 } },
      { text: "make bootstrap-quick", options: { color: C.white, fontFace: "Consolas", fontSize: 16, bold: true, breakLine: true } },
      { text: "  ", options: { fontSize: 8, breakLine: true } },
      { text: "# Brings up Neo4j + Spark + Jupyter, downloads raw data, runs all 10 ingest steps.", options: { color: C.muted, fontFace: "Consolas", fontSize: 12, italic: true } },
    ],
    { x: 0.85, y: 2.1, w: 11.6, h: 1.65, valign: "top", margin: 0 }
  );

  // Phases panel
  card(s, 0.6, 4.05, 12.1, 2.1);
  s.addShape(pres.shapes.RECTANGLE, {
    x: 0.6, y: 4.05, w: 12.1, h: 0.5, fill: { color: C.navy }, line: { color: C.navy },
  });
  s.addText("Six idempotent phases (re-runnable on partial failure)", {
    x: 0.85, y: 4.05, w: 11.5, h: 0.5,
    fontSize: 13, fontFace: FONT_HEAD, bold: true,
    color: C.white, valign: "middle", margin: 0,
  });
  const phases = [
    "Cache FIBO subset",
    "Bring up stack",
    "Bootstrap n10s + ontology + shapes",
    "Download raw datasets",
    "make ingest-all (10 steps)",
    "Post-load SHACL validate",
  ];
  phases.forEach((p, i) => {
    const col = i % 3, row = Math.floor(i / 3);
    const x = 0.85 + col * 3.95, y = 4.7 + row * 0.65;
    numberedBadge(s, i + 1, x, y, 0.4);
    s.addText(p, {
      x: x + 0.55, y, w: 3.4, h: 0.4,
      fontSize: 12, fontFace: FONT_BODY,
      color: C.slate, valign: "middle", margin: 0,
    });
  });

  // Bottom URL strip
  card(s, 0.6, 6.4, 12.1, 0.7, C.bgSoft);
  s.addText(
    [
      { text: "Neo4j browser  ",   options: { bold: true, color: C.navy } },
      { text: "localhost:7474  •  ",options: { color: C.slate } },
      { text: "Spark UI  ",         options: { bold: true, color: C.navy } },
      { text: "localhost:8080  •  ",options: { color: C.slate } },
      { text: "Jupyter  ",          options: { bold: true, color: C.navy } },
      { text: "localhost:8888",     options: { color: C.slate } },
    ],
    { x: 0.6, y: 6.4, w: 12.1, h: 0.7, fontSize: 13, fontFace: FONT_BODY, align: "center", valign: "middle", margin: 0 }
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Slide 13 — Closing / design choices (dark)
{
  const s = darkSlide();

  // Top kicker
  s.addText("DESIGN CHOICES", {
    x: 0.8, y: 0.6, w: 11.7, h: 0.35,
    fontSize: 12, fontFace: FONT_HEAD, bold: true,
    color: C.tealLt, charSpacing: 6, margin: 0,
  });
  s.addText("Why these decisions, not others", {
    x: 0.8, y: 0.95, w: 11.7, h: 0.7,
    fontSize: 30, fontFace: FONT_HEAD, bold: true,
    color: C.white, margin: 0,
  });

  const choices = [
    { t: "FIBO 2-tier",         d: "Reuse FIBO classes for interop, extend in altdata.ttl for things FIBO doesn't model." },
    { t: "Universe filter",     d: "~80 curated semis means dense graph + interesting answers, not diluted general KG." },
    { t: "Spark-side resolution",d: "Deterministic, fast, and resolution_confidence lands as a graph property for filtering." },
    { t: "SHACL twice",          d: "Per-row pre-load + graph-resident post-load catch different bug classes cheaply." },
    { t: ":Resource super-label",d: "Lets n10s's unique-URI constraint apply uniformly across every node type." },
    { t: "Local Docker",         d: "Reproducible, no paywalls, lifts cleanly to Aura + Databricks if needed later." },
  ];

  // 2 cols × 3 rows of cards on dark bg — sized so the bottom row clears the CTA strip
  const cardW = 5.85, cardH = 1.3, gapX = 0.4, gapY = 0.2;
  choices.forEach((c, i) => {
    const col = i % 2, row = Math.floor(i / 2);
    const x = 0.8 + col * (cardW + gapX), y = 2.0 + row * (cardH + gapY);
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: cardW, h: cardH,
      fill: { color: C.navyMid }, line: { color: C.navyMid },
    });
    s.addShape(pres.shapes.RECTANGLE, {
      x, y, w: 0.08, h: cardH, fill: { color: C.amber }, line: { color: C.amber },
    });
    s.addText(c.t, {
      x: x + 0.3, y: y + 0.2, w: cardW - 0.5, h: 0.45,
      fontSize: 16, fontFace: FONT_HEAD, bold: true,
      color: C.white, margin: 0,
    });
    s.addText(c.d, {
      x: x + 0.3, y: y + 0.7, w: cardW - 0.5, h: 0.7,
      fontSize: 13, fontFace: FONT_BODY,
      color: "E2E8F0", margin: 0,
    });
  });

  // Page number — top right, away from the cards and CTA strip
  s.addText("15 / 15", {
    x: W - 1.4, y: 0.6, w: 0.8, h: 0.35,
    fontSize: 10, fontFace: FONT_BODY,
    color: C.tealLt, align: "right", margin: 0,
  });

  // Bottom CTA strip
  s.addShape(pres.shapes.RECTANGLE, {
    x: 0, y: H - 0.7, w: W, h: 0.7,
    fill: { color: C.navyMid }, line: { color: C.navyMid },
  });
  s.addText("Clone, run, query.", {
    x: 0.8, y: H - 0.65, w: 6, h: 0.35,
    fontSize: 17, fontFace: FONT_HEAD, bold: true,
    color: C.white, valign: "middle", margin: 0,
  });
  s.addText("github.com/akshaydeshneni/Alternate-Data-Knowledge-Graph", {
    x: W - 6.5, y: H - 0.55, w: 6.0, h: 0.4,
    fontSize: 12, fontFace: "Consolas",
    color: C.tealLt, align: "right", valign: "middle", margin: 0,
  });
}

// ─────────────────────────────────────────────────────────────────────────────
pres.writeFile({ fileName: "AltData-KG-Semiconductors.pptx" })
  .then(name => console.log("Wrote", name));
