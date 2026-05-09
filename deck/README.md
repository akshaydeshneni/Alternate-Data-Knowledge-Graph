# Project deck

13-slide PowerPoint summary of the project. Useful for portfolio reviews, interview prep, or showing to teammates.

## Pre-built artifact

[`AltData-KG-Semiconductors.pptx`](AltData-KG-Semiconductors.pptx) — open in PowerPoint, Keynote, or Google Slides.

## Rebuilding

```bash
cd deck
npm install              # one-time
node build_deck.js       # regenerates AltData-KG-Semiconductors.pptx
```

The deck is built declaratively with [pptxgenjs](https://gitbrent.github.io/PptxGenJS/). Edit [build_deck.js](build_deck.js) to change content or styling — every slide is in a numbered comment block (`// Slide 1`, `// Slide 2`, ...).

## Slides

1. Title
2. **Glossary** — every acronym used in the deck (LEI, CIK, CUSIP, NAICS, SHACL, FIBO, OSAT, ...)
3. Why this exists — buy-side firms run on knowledge graphs
4. Why semiconductors — with **doughnut chart** of universe by segment
5. Architecture — pipeline + storage + key callouts
6. **Graph schema visualization** — `:SemiconductorCompany` hub with 7 satellite node types and labeled edges
7. Tech stack (versioned + pinned)
8. Datasets — 7 sources + **horizontal bar chart** of approximate graph rows landed (log scale)
9. Ontology — FIBO 11 modules + altdata extension
10. Entity resolution — six-rung LEI fallback chain
11. SHACL — pre-load and post-load validation
12. Demo — eight industry-insight queries
13. Sample Cypher — Q4 CHIPS Act beneficiaries with parent rollup
14. How to run — `make bootstrap` + URLs
15. Design choices — closing summary

## Visual style

- **Palette:** Midnight Executive (`0F1F3D` navy + `0D9488` teal + `F59E0B` amber accents on a `FFFFFF` content background).
- **Visual motif:** numbered teal circular badges, repeated across architecture, datasets, queries, and design-choice slides.
- **Sandwich structure:** dark title and closing slides bookend light content slides.
