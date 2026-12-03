# Analysis feature

The `/analysis` section is organized by published analysis so page copy, UI, data and tests stay close together.

## Catalog

- `catalog/AnalysisPage.tsx`: cards shown at `/analysis`.
- `catalog/AnalysisCard.tsx`: shared catalog card, including the image slot and publication date.
- `catalog/fireSeasonReview.ts`: shared title, description, PDF link, cover image and publication date for the 2026 fire-season retrospective.
- `catalog/AnalysisPromo.tsx` and `catalog/AnalysisPromo.css`: static homepage banner. The first item is featured with description and call to action; the others are listed beside it with topic label and date. Current order (editorial choice): yearly report (featured), fire-season retrospective, AntiNERO contract network, West Attica fire analysis, plus an "all analyses" link to `/analysis`. No automatic rotation; columns stack below 760px. Reorder the `items` array to change the featured analysis.
- `catalog/AnalysisCatalog.css` and `catalog/AnalysisCard.css`: catalog layout and card styling.
- `app/analysis/index.html`: prerendered shell for `/analysis` with SEO meta tags and a crawlable summary (search engines and LLM crawlers) listing every published analysis, including AntiNERO. Registered as a Vite build input (`vite.config.ts`) and a Vercel rewrite (`vercel.json`), same as the statistics and AntiNERO pages below. Update it whenever an analysis is added to or removed from the catalog.

The catalog automatically sorts cards by publication date, newest first: the yearly financial report, the methodology guide, the fire-season retrospective, the West Attica interactive fire analysis, then the AntiNERO contract network. Cards without a displayed publication date, such as statistics, appear last. This order applies in both languages.

The statistics card shows `↻ Τα δεδομένα ενημερώνονται αυτόματα` instead of its first publication date; the historical provenance below is retained.

Publication dates use the first introduction of each analysis, checked against GitHub history:

| Analysis | Date | Provenance |
| --- | --- | --- |
| Methodology guide | 2026-11-18 | Publication date requested by the user; moved from a standalone draft page into `/analysis/methodology_guide`. |
| Fire-season retrospective 2026 | 2026-11-03 | Date requested for its addition to the catalog; [WWF PDF](https://wwfeu.awsassets.panda.org/downloads/anaskopisi2026f2.pdf). |
| West Attica interactive fire analysis | 2026-09-14 | [First standalone page, assets and sitemap entry](https://github.com/troboukis/2026_fire_protection/commit/0e5bc259ba81ec54fc2d62d31dd641b5d185c381). Its catalog card was added on [2026-09-22](https://github.com/troboukis/2026_fire_protection/commit/78007ef01d029c598470cce9967bffc9c790fa8b). |
| Statistical analysis | 2026-02-27 | [First `ContractAnalysis` component, rendered on the homepage](https://github.com/troboukis/2026_fire_protection/commit/3a00707969c903fb16d53dcc747a261e0ae7056f). It moved to `/analysis` on [2026-03-08](https://github.com/troboukis/2026_fire_protection/commit/1c0b5424969a63597b02b55065409d45e22390fa), then `/analysis/statistics` on [2026-09-12](https://github.com/troboukis/2026_fire_protection/commit/4a6c5f5eb2c6ad07b496282f68a13946a6fb197b). |
| AntiNERO West Attica contract network | 2026-09-12 | [First page and catalog card](https://github.com/troboukis/2026_fire_protection/commit/4a6c5f5eb2c6ad07b496282f68a13946a6fb197b). |
| Yearly financial report 2026 | 2026-11-21 | Publication date requested by the user; [first report implementation](https://github.com/troboukis/2026_fire_protection/commit/fdc6206bbca01cf7ebe4870be5d5808ef2a018cf). |

## Methodology guide

- Route: `/analysis/methodology_guide` (prerendered shell `app/analysis/methodology_guide/index.html`, Vite input, entry in `src/seo/pages.json` and `APP_PAGE_PATHS`; the sitemap and both `vercel.json` files are regenerated with `npm run metadata:generate`).
- `methodology-guide/MethodologyGuidePage.tsx`: route shell and back navigation.
- `methodology-guide/MethodologyGuide.tsx`: the guide for journalists in other countries (selection criteria, Venn steps, Diavgeia rule, title tester, keyword lists, data sources, fire-data code, research questions, pitfalls).
- `methodology-guide/guideData.ts`: CPV and keyword lists and a TypeScript port of the matching rules. They mirror `src/fetch_kimdis_procurements.py` and `src/keyword_exclusions.py`; update both together. `MethodologyGuide.test.ts` checks the worked examples and the grouping of every negative keyword.
- English: `/en/analysis/methodology_guide` uses the same component and reviewed DeepL/editorial catalogues. The original Greek sample titles, matching roots, tester input/matches and copied keyword/CPV payloads stay unchanged. Code comments are localized through `guideCode.ts`; executable identifiers, URLs and numeric parameters remain exact.
- Card image: `app/public/social/methodology-guide.svg`.

## Fire-season retrospective 2026

The catalog and homepage promo link directly to the [WWF PDF](https://wwfeu.awsassets.panda.org/downloads/anaskopisi2026f2.pdf), with the supplied cover at `app/public/social/fire-season-review-2026.png` (1624 × 1368). This is separate from the yearly financial report below; it has no local article route.

## Statistical analysis

- `statistics/StatisticalAnalysisPage.tsx`: route shell and back navigation.
- `statistics/StatisticalAnalysis.tsx`: data loading and the main analysis layout.
- `statistics/analysisData.ts`: types, normalization and aggregate calculations.
- `statistics/AnalysisCharts.tsx`: monthly bar chart, breakdown bars and the interactive sunburst.
- `statistics/DirectAwardHistogram.tsx`: direct-award distribution.
- `statistics/TopAuthoritiesSection.tsx`: contracting-authority ranking.
- `statistics/StatisticalAnalysis.css`: statistical-analysis charts, tables and responsive styling.
- The database RPC is defined in `sql/044_contract_analysis_rpc.sql` and mirrored in `sql/900_frontend_api_setup.sql`.

## Yearly report 2026

- Route: `/analysis/yearly_report` (prerendered shell `app/analysis/yearly_report/index.html`, Vite input and Vercel rewrites in both `vercel.json` files).
- `yearly-report/YearlyReportPage.tsx`: route shell and back navigation.
- `yearly-report/YearlyReport.tsx`: the report text. Every number is read from the generated snapshot, and every sentence whose wording depends on the data (rises, falls, rankings, empty categories) is conditional, because the snapshot changes every day.
- `yearly-report/ReportCharts.tsx`: SVG charts (columns, grouped and stacked columns, horizontal stacks, log histogram, bar list) with hover/focus tooltips and a data table under every chart.
- `yearly-report/reportData.ts`: the explicit type of the snapshot (so a new day's values, empty lists or nulls never break the build), lookups and Greek number formatting. `reportData.test.ts` checks the snapshot arithmetic; `YearlyReport.test.ts` renders the page with the current snapshot.
- `yearly-report/data/yearlyReport2026.generated.json`: audience-facing aggregates. Do not edit it by hand.

The report covers 1/1/2026 up to the day of the build, capped at 31/12/2026. Amounts are without VAT (Diavgeia amounts are divided by 1.24, except payroll and other VAT-free payments), the total is the 2026 contracts plus the 2026 payments that are not linked to any contract, and records about the fire safety of buildings and facilities are left out of every figure (never deleted). The rules are in the builder and in `data/reports/yearly-report-2026/README.md`.

`.github/workflows/yearly-report-refresh.yml` rebuilds the report every evening and after every "Daily Data Refresh" run, checks that the page type-checks and renders, and commits the regenerated files. It stops after 1/1/2027 unless run by hand with `force`. To rebuild by hand from the repository root (read-only database access):

```bash
.fireprotection/bin/python scripts/reports/yearly-report-2026/build_yearly_report.py
```

The builder also writes `data/reports/yearly-report-2026/` (full results, per-contract and per-payment CSV files with the scope status of every record, and the fact-check guide `README.md`). `--snapshot` freezes the rows that are counted and `--out-root` writes a trial build elsewhere.

## AntiNERO West Attica

- `antinero/AntineroPage.tsx`: published report page.
- `antinero/AntineroNetwork.tsx`: interactive network.
- `antinero/Antinero.css`: report and network styling.
- `antinero/data/`: frontend graph logic, physics and generated publication snapshot.
- `data/reports/antinero-west-attica/`: reviewed research and editorial publication inputs.
- `scripts/reports/antinero-west-attica/`: dataset, classification and publication builders.

Do not edit `antinero/data/antineroReport.generated.json` directly. Edit the reviewed source material under `data/reports/antinero-west-attica/`, then run `python scripts/reports/antinero-west-attica/build_publication.py`.

Place page preview images under `app/public/social/`. The published analysis cards use `fire-season-review-2026.png`, `west-attica-fire-2026.png`, `statistical-analysis.png` and `antinero-west-attica.png`.
