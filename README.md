# fire_protection_2026

Project structure:

```text
.
├── data/
│   └── 2026_diavgeia.csv
├── src/
│   └── fetch_diavgeia.py
├── state/
│   └── state.json
├── logs/
│   └── fetch_runs.csv
└── fetch_diavgeia.py
```

- `src/fetch_diavgeia.py`: core fetch + enrich + persist logic
- `data/2026_diavgeia.csv`: dataset output
- `state/state.json`: incremental fetch checkpoint
- `logs/fetch_runs.csv`: run history (timestamp, fetched count, CSV update flag, success/error)
- `fetch_diavgeia.py`: root launcher for backward-compatible execution

Run:

```bash
python fetch_diavgeia.py
```

## Αναδρομικός έλεγχος κατάστασης συμβάσεων ΚΗΜΔΗΣ

Από τη ρίζα του repository:

```bash
.fireprotection/bin/python src/audit_kimdis_contracts.py --year "$(TZ=Europe/Athens date +%Y)"
```

Η παραπάνω εντολή χρησιμοποιεί το τρέχον ημερολογιακό έτος. Για άλλο έτος
δίνεται η επιθυμητή τιμή στο `--year`. Ελέγχονται όλες οι ήδη αποθηκευμένες
συμβάσεις που ανήκουν στο επιλεγμένο έτος βάσει ΑΔΑΜ, υπογραφής ή ανάρτησης. Περιλαμβάνει ακυρωμένες και
παλιότερες εκδόσεις, χωρίς φίλτρα ποσού, CPV ή αναδόχου. Εμφανίζει progress bar
και, για κάθε διαφορά, το ΑΔΑΜ και τις προηγούμενες/νέες τιμές.
**Η προεπιλεγμένη εκτέλεση ενημερώνει αμέσως τη βάση**, με ξεχωριστή συναλλαγή
και επαλήθευση ανά σύμβαση.

Ελέγχονται και συγχρονίζονται η ακύρωση και τα στοιχεία της, προηγούμενο/επόμενο
ΑΔΑΜ, ενδείξεις τροποποίησης/παράτασης, ημερομηνίες υπογραφής/έναρξης/λήξης και
διάρκεια. Για κάθε ΑΔΑΜ το script στέλνει μόνο `referenceNumber`, χωρίς
`dateFrom`, `dateTo` ή χρονικά παράθυρα 180 ημερών.

Προαιρετικός έλεγχος χωρίς ενημερώσεις:

```bash
.fireprotection/bin/python src/audit_kimdis_contracts.py --year "$(TZ=Europe/Athens date +%Y)" --dry-run
```

Με το `--reference-number` και το ακριβές ΑΔΑΜ μπορεί να περιοριστεί
ο έλεγχος σε μία συγκεκριμένη αποθηκευμένη σύμβαση.
Οι προηγούμενες τιμές, οι απαντήσεις του API και το αποτέλεσμα κάθε ενημέρωσης
αποθηκεύονται στο ignored `exports/kimdis-audit-<έτος>/<εκτέλεση>/`. Η διακοπή με Ctrl-C
διατηρεί τις ολοκληρωμένες διορθώσεις· επόμενη εκτέλεση επανελέγχει τα δεδομένα.

Αποτυχημένη/ελλιπής απάντηση, απουσία από το API, ταυτόχρονη αλλαγή της εγγραφής,
ή απάντηση που αναιρεί γνωστή ακύρωση/σύνδεση καταγράφεται ως μη ολοκληρωμένος
έλεγχος και δεν προκαλεί αυτόματη διαγραφή ή επανενεργοποίηση. Η απόσυρση πράξης
(`revoked`) καταγράφεται για χωριστό έλεγχο, επειδή δεν υπάρχει αντίστοιχο πεδίο
στο σημερινό σχήμα. Αν μείνουν σφάλματα ή ανεξέλεγκτες εγγραφές, η εντολή
επιστρέφει μη μηδενικό exit code. Δεν γίνεται εισαγωγή νέων συμβάσεων ή αλλαγή
ποσών, αναδόχων, ταξινομήσεων, CSV ή checkpoints της κανονικής συλλογής.

Στοχευμένες δοκιμές χωρίς πρόσβαση σε API/βάση:

```bash
.fireprotection/bin/python -m pytest scripts/test_audit_kimdis_contracts.py
```

## Current fires data source

The live `public.current_fires` dataset and the homepage fire ticker are sourced from the Hellenic Fire Service JSON feed:

- URL: `https://symvanta.fireservice.gr/index.php?feed=1`
- Collector: `src/scrape_forest_fires.py`; only `buckets.forest` is collected.
- Apply `sql/071_current_fires_json_feed.sql` before the first update. It adds a stable Fire Service ID and coordinate provenance to the existing table, and protects official feed coordinates from FIRMS replacement. No history table or snapshot files are created.
- Status codes 3/4/5 remain active; 6 means `ΛΗΞΗ`. Previously active incidents missing from a complete, valid, recent forest snapshot become `ΛΗΞΗ` and `is_current=false` without being deleted. A valid empty forest list closes the previously active incidents; missing/malformed/stale feed data causes no incident writes.
- Native coordinates take priority; Google is only a fallback for missing coordinates. Original incident JSON and the latest feed metadata are kept in each row's `raw` field. A unique legacy match preserves its primary key and 112 links.
- HTTP 304 causes no writes. The conditional ETag comes from a successfully stored recent snapshot, with no runner-local state files. Refreshes update only changed rows in one transaction.
- Preview using `python src/scrape_forest_fires.py --dry-run`. It uses a read-only database session and makes no Google/OpenAI calls.

On a feed network or HTTP failure, the collector automatically runs
`src/fetch_pyrosvestiki_fires.py` as a fallback (disabled during dry runs). Invalid JSON,
unknown forest statuses and stale snapshots stop the update without invoking X.
The fallback reads forest-fire posts
from the official `@pyrosvestiki` X account, follows reply threads, extracts and geocodes
one fire location, and stores it in `public.current_fires` with explicit X source metadata.
X-sourced fires are displayed as current only for 24 hours after their latest relevant post.
Already processed post IDs are read from the database so subsequent runs do not repeat LLM
or geocoding requests.

The homepage `NewsTicker` also uses `public.current_fires` to mark news articles that refer to an active fire. Hovering an article with an active-fire marker dispatches the same map highlight event used by the fire ticker.

## News fires data source

The `public.news_fires` dataset stores recent fire-related news articles from Greek news listings:

- Sources: Καθημερινή, News247, in.gr, ΕφΣυν, and Πρώτο Θέμα
- Scraper: `src/fetch_news_fires.py`
- State file: `logs/news_fires_state.json`
- Runner: `scripts/run_news_fires_and_push_state.sh`
- GitHub workflow: `.github/workflows/news-fires-refresh.yml`
- Uniqueness: one row per article URL

The scraper incrementally scans listing pages, filters likely fire articles, extracts one geographic area with an LLM, geocodes it, maps coordinates to a municipality polygon, and upserts rows into `public.news_fires`.

The homepage `NewsTicker` reads from `get_news_ticker_articles()` instead of raw table reads. That RPC returns all articles published today when there are at least five; otherwise it returns the latest ten articles overall. It also decorates rows with `active_fire_incident_key` when the article municipality has an active fire. The component listens to realtime changes on `news_fires` and `current_fires`.

Run the news-fire refresh locally:

```bash
./scripts/run_news_fires_and_push_state.sh
```

One-command local fetch + git sync:

```bash
./scripts/run_fetch_and_sync.sh
```

Script behavior:
- auto-commits any existing local changes first
- pulls latest `origin/main` with rebase
- runs `fetch_diavgeia.py` (PDF download is disabled by default)
- runs `fetch_kimdis_procurements.py`, `src/fetch_copernicus.py`, and DB ingest when enabled
- automatic DB ingest excludes the static `fund` table; reload it only intentionally
- the ERD DB ingest is incremental for `public.procurement`; it does not make the DB an exact mirror
  of `data/raw_procurements.csv` unless the procurement stack is reset first
- the default ERD DB ingest also runs an excluded-keyword prune after payment upsert; use the
  manual `--skip-prune-excluded-procurements` mode below for restore/recovery loads where rows
  must be inserted without any destructive keyword deletion
- does not run `locate_work`; that step is separate via `src/run_locate_work_updates.py`
- commits changed artifacts (`data/`, `state/`, `logs/`)
- pushes to `origin/main`

Useful flags for `run_fetch_and_sync.sh`:
- `DOWNLOAD_DIAVGEIA_PDFS=1`: enable Diavgeia PDF download + parse during fetch step
- `RUN_DB_INGEST=1`: run DB ingestion scripts (including `ingest_raw_procurements.py`)
- `REBUILD_ORG_MAPPINGS=1`: rebuild `org_to_municipality*.csv` from rules (disabled by default to preserve curated mappings)

Examples:

```bash
./scripts/run_fetch_and_sync.sh
DOWNLOAD_DIAVGEIA_PDFS=1 ./scripts/run_fetch_and_sync.sh
RUN_DB_INGEST=1 ./scripts/run_fetch_and_sync.sh
REBUILD_ORG_MAPPINGS=1 ./scripts/run_fetch_and_sync.sh
DOWNLOAD_DIAVGEIA_PDFS=1 RUN_DB_INGEST=1 ./scripts/run_fetch_and_sync.sh
```

## Delete procurements by keywords

Use `scripts/delete_procurements_by_keywords.py` to remove contracts from `public.procurement` when selected text fields contain specific keywords.

Default behavior is dry-run only. The script prints a JSON preview with:
- matched procurement count
- affected dependent rows (`payment`, `payment_beneficiary`, `cpv`, `diavgeia_procurement`, `works`)
- a sample preview of matching contracts

Add `--apply` only after verifying the preview.

Examples:

```bash
./.fireprotection/bin/python scripts/delete_procurements_by_keywords.py \
  --keyword καθαρισμός \
  --keyword αποψίλωση

./.fireprotection/bin/python scripts/delete_procurements_by_keywords.py \
  --keywords-file data/keywords/to_remove.txt \
  --match-mode all \
  --apply
```

Supported options:
- `--keyword <value>`: repeat for multiple keywords or phrases
- `--keywords-file <path>`: load one keyword/phrase per line, `#` comments ignored
- `--column <name>`: search specific columns; default is `title` and `short_descriptions`
- `--match-mode any|all`: match any keyword or require all keywords
- `--preview-limit <N>`: limit preview rows in JSON output
- `--apply`: execute the delete instead of previewing it

Text matching is normalized before comparison:
- not case-sensitive
- ignores Greek tonos/diacritics
- normalizes final sigma (`ς -> σ`)
- ignores spaces and special characters such as `-`, `/`, `_`, punctuation

This means values like `καθαρισμός`, `Καθαρισμος`, and `κα-θα/ρι_σμός` are treated as equivalent during matching.

## Local PDF pipeline

PDFs are stored locally in `pdf/` (excluded from git via `.gitignore`).

### PDF references between Diavgeia decisions and contracts

`scripts/sync_diavgeia_contract_pdf_links.py` reads references in both directions.
Its last successful extraction is stored in `diavgeia.pdf_link_scan` or
`procurement.pdf_link_scan`; confirmed pairs remain in `diavgeia_procurement`.
The runtime cache is not committed to Git. Apply `sql/066_add_pdf_link_scan.sql`
(also included in `sql/900_frontend_api_setup.sql`) before using this script.

```bash
# Preview using database scans, without downloading or changing records.
python scripts/sync_diavgeia_contract_pdf_links.py --cached-only

# Process pending PDFs and atomically save each successful scan and its links.
python scripts/sync_diavgeia_contract_pdf_links.py --apply
```

Scans are reused only when the source fingerprint and extractor version match.
An empty reference list records a successful check without findings. References
to documents not yet imported are retained for matching in later runs. Failed
attempts are logged in the run's `exports/` directory and leave the previous
successful scan intact. `--refresh` explicitly downloads and reprocesses PDFs.

For a one-time migration from the former JSON cache, keep the local PDFs/text
and run `scripts/migrate_diavgeia_pdf_link_scans.py` first in preview mode, then
with `--apply`. It verifies text/PDF hashes, reextracts references, archives the
entire JSON and database pre-state under `backupDB/`, and preserves all bridge
links. Missing source documents remain in the archive. It refuses to overwrite
existing scans. The former `state/diavgeia_contract_pdf_links.json` is ignored.
Each filename is derived from `documentUrl` as the code after `/doc/`, with `.pdf` suffix.
Example: `https://diavgeia.gov.gr/doc/9ΚΠΣΩ1Ε-ΕΑ0` -> `pdf/9ΚΠΣΩ1Ε-ΕΑ0.pdf`.

The pipeline does two steps:
- download missing PDFs from `documentUrl`
- parse local PDFs and build `data/pdf_pages_dataset.csv`

Current parser output is **one row per PDF** (not one row per page):
- `ada`
- `file_name`
- `page_count`
- `text` (all pages concatenated)
- `text_length`
- `parse_error`

### Command reference (`src/pdf_pipeline.py`)

Base command:

```bash
./.fireprotection/bin/python src/pdf_pipeline.py
```

1. Full pipeline (download missing PDFs + build dataset)

```bash
./.fireprotection/bin/python src/pdf_pipeline.py
```

What it does:
- reads source records from `data/2026_diavgeia.csv`
- downloads only missing PDFs into `pdf/`
- parses local PDFs
- writes aggregated text dataset to `data/pdf_pages_dataset.csv`
- appends run stats to `logs/pdf_pipeline_runs.csv`

2. Download only (no parsing / no dataset rebuild)

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --download-only
```

What it does:
- reads `documentUrl` values from the source CSV
- downloads only PDFs that do not already exist in `pdf/`
- skips dataset generation
- still logs the run

3. Build only (parse existing local PDFs only)

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --build-only
```

What it does:
- does not download anything
- parses PDFs already present in `pdf/`
- rewrites `data/pdf_pages_dataset.csv`
- logs parsing counters

4. Test on a small subset (`--limit`)

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --limit 100
```

What it does:
- limits both download scanning and PDF parsing to the first `100` records/files
- useful for smoke tests and debugging

5. Faster local parsing with multiple workers (`--workers`)

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --build-only --workers 4
```

What it does:
- parses PDFs in parallel (processes)
- speeds up the build step on multi-core machines
- only affects the parsing/build step (downloads are still sequential)

6. Increase HTTP timeout for slow downloads (`--timeout`)

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --download-only --timeout 120
```

What it does:
- increases PDF download read timeout (seconds)
- useful for slow network responses / large files

7. Use custom input/output paths

```bash
./.fireprotection/bin/python src/pdf_pipeline.py \
  --source-csv data/2026_diavgeia.csv \
  --pdf-dir pdf \
  --pages-dataset data/pdf_pages_dataset.csv
```

What it does:
- overrides default source CSV / PDF storage directory / output dataset path

8. Common combinations

Download a subset only:

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --download-only --limit 50
```

Build a subset with parallel parsing:

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --build-only --limit 200 --workers 6
```

Run full pipeline with custom timeout and parallel build:

```bash
./.fireprotection/bin/python src/pdf_pipeline.py --timeout 120 --workers 4
```

### CLI flags and what each does

- `--source-csv <path>`: source CSV containing at least `ada` and `documentUrl`
- `--pdf-dir <path>`: local folder where PDFs are stored/read
- `--pages-dataset <path>`: output CSV path for parsed PDF text dataset (one row per PDF)
- `--limit <N>`: process only the first `N` records/files (useful for testing)
- `--workers <N>`: number of worker processes for PDF parsing (`--build-only` or full run build step)
- `--download-only`: run only the download step
- `--build-only`: run only the parsing/dataset build step
- `--timeout <seconds>`: HTTP read timeout for PDF downloads (connect timeout is fixed at 10s)

Note:
- `--download-only` and `--build-only` are mutually exclusive (cannot be used together)

### Run logging

Every run appends one row to `logs/pdf_pipeline_runs.csv`, including:
- download counters (`records_scanned`, `downloaded`, `skipped_existing`, `skipped_missing_url`, `failed_downloads`)
- parsing counters (`pdf_files_seen`, `parsed_pdfs`, `parsed_pages`, `parse_errors`)
- `success`
- `error_message`

## Local Relevance Filter (Subject + PDF)

This is a **separate local-only post-processing step** that runs **after**:

1. `fetch_diavgeia.py` (raw records + decision-type enrichments, optional PDF embed)
2. `pdf_pipeline.py` (download + parse PDFs)

It checks whether each new record is relevant to forest-fire prevention/suppression using:
- the decision `subject`
- the parsed PDF text (looked up by `ada`)

If at least one keyword is found in either source, the row is marked relevant and included in the filtered dataset.

### Why this is local-only

This step depends on local PDF artifacts and parsed PDF text, which are large and operationally unsuitable for GitHub Actions in this project.

Local-only components:
- PDF downloading (`src/pdf_pipeline.py`)
- PDF parsing (`src/pdf_pipeline.py`)
- Relevance filtering (`src/filter_relevance.py`)

`src/filter_relevance.py` includes a CI guard and will refuse to run in CI/GitHub Actions unless explicitly overridden with `--allow-ci`.

### Strategy (simple boolean rule)

For each row in `data/2026_diavgeia.csv` without a saved `is_relevant` decision:

- `subject_match = any(keyword in normalized(subject))`
- `pdf_match = any(keyword in normalized(pdf_text_for_same_ada))`
- `is_relevant = subject_match OR pdf_match`

No scoring / ranking is used.

Saved `True` and `False` decisions are preserved. Routine runs evaluate only
unfinished rows and skip the PDF lookup when there is nothing new to evaluate.
Historical recomputation is an explicit maintenance operation through
`apply_relevance_filter()`, rather than part of each refresh.

### Important implementation detail (no dataframe join)

To avoid inflating the raw dataset or doing a heavy merge:

- the script reads `data/pdf_pages_dataset.csv` using only columns `ada` and `text`
- builds an in-memory lookup dictionary: `ada -> text`
- checks PDF text per row using `ada`

This means:
- no large text join into `data/2026_diavgeia.csv`
- no duplication of PDF text inside the raw dataset

### Text normalization used before matching

Both keywords and text (`subject`, PDF text) are normalized before matching:
- lowercase
- remove Greek tonos/diacritics
- normalize final sigma (`ς -> σ`)
- replace punctuation/symbols with spaces
- collapse multiple spaces

This allows matching regardless of:
- accents (e.g. `δασικών` vs `δασικων`)
- uppercase/lowercase
- punctuation differences

### Inputs / Outputs (spec)

Inputs:
- `data/2026_diavgeia.csv` (raw dataset)
- `data/pdf_pages_dataset.csv` (parsed PDF text dataset, one row per PDF; must include `ada`, `text`)

Outputs:
- updates `data/2026_diavgeia.csv` by adding/updating relevance columns
- writes `data/2026_diavgeia_filtered.csv` (only `is_relevant == True`)
- appends run metrics to `logs/relevance_filter_runs.csv`

Database feed source:
- `data/2026_diavgeia_filtered.csv`

### Relevance columns added to `data/2026_diavgeia.csv`

- `subject_match` (`True/False`)
- `pdf_match` (`True/False`)
- `pdf_available_for_filter` (`True/False`)
  - `True` if parsed PDF text exists for that `ada`
  - `False` if no parsed PDF text is available (missing PDF / parse failure / no row)
- `is_relevant` (`True/False`)
- `matched_keywords_subject`
  - matched keyword(s) from `subject`
  - cleanup rule: `[] -> empty`, `[x] -> x`, `[x,y] -> list`
- `matched_keywords_pdf`
  - matched keyword(s) from PDF text
  - same cleanup rule as above

### Filtered dataset (`data/2026_diavgeia_filtered.csv`)

Contains:
- all columns from `data/2026_diavgeia.csv`
- only rows where `is_relevant == True`

Recommended use:
- use this file as the source for database ingestion

### Command reference (`src/filter_relevance.py`)

Base command (local):

```bash
./.fireprotection/bin/python src/filter_relevance.py
```

What it does:
- loads raw dataset
- loads parsed PDF text lookup by `ada`
- computes relevance columns in raw dataset
- writes filtered dataset

Custom paths:

```bash
./.fireprotection/bin/python src/filter_relevance.py \
  --input-csv data/2026_diavgeia.csv \
  --pdf-pages-dataset data/pdf_pages_dataset.csv \
  --filtered-output data/2026_diavgeia_filtered.csv \
  --log-csv logs/relevance_filter_runs.csv
```

Progress frequency:

```bash
./.fireprotection/bin/python src/filter_relevance.py --progress-every 100
```

CI override (not recommended):

```bash
./.fireprotection/bin/python src/filter_relevance.py --allow-ci
```

### Relevance filter run log (`logs/relevance_filter_runs.csv`)

Each run appends one row including:
- `run_started_at_local`
- `input_csv`
- `pdf_pages_dataset`
- `filtered_output_csv`
- `keywords_count`
- `rows_total`
- `rows_relevant`
- `rows_not_relevant`
- `rows_subject_match`
- `rows_pdf_match`
- `rows_pdf_available`
- `filtered_rows_written`
- `success`
- `error_message`

### Keyword list source

The keyword list is defined in:
- `src/filter_relevance.py` -> `RELEVANCE_KEYWORDS`

Update that list to refine recall/precision. After any keyword change, re-run the relevance filter locally to regenerate:
- `data/2026_diavgeia.csv` relevance columns
- `data/2026_diavgeia_filtered.csv`

### Recommended local pipeline order

1. `./.fireprotection/bin/python fetch_diavgeia.py`
2. `./.fireprotection/bin/python src/pdf_pipeline.py` (or `--build-only` if PDFs already downloaded)
3. `./.fireprotection/bin/python src/filter_relevance.py`

### Operational notes / limitations

- If PDF text extraction failed (or the PDF is unavailable), `pdf_match` may be `False` even for a relevant record.
- This is why the filter checks both `subject` and PDF text.
- The raw dataset remains the audit source; the filtered dataset is the operational source for DB ingestion.

## Daily automated collection (GitHub Actions)

A workflow is included at `.github/workflows/daily-fetch.yml` and runs:

- every day at `03:00` UTC
- on manual trigger (`workflow_dispatch`)

To enable automation:

```bash
git add .
git commit -m "chore: setup daily Diavgeia automation"
git branch -M main
git remote add origin <your-github-repo-url>
git push -u origin main
```

Then in GitHub:

1. Open the repository `Settings` -> `Actions` -> `General`
2. Ensure actions are allowed and workflow permissions allow read/write
3. Open the `Actions` tab and run `Daily Diavgeia Fetch` once manually

## Database schema (Supabase/Postgres)

The initial relational schema is in `sql/001_init_schema.sql`.
It creates:
- `organization` (one organization to many records)
- `record` (main records, each linked to one organization)
- `file` (one-to-one with `record` via `ada`)

To create tables:

1. Open your Supabase project
2. Go to `SQL Editor`
3. Paste and run the contents of `sql/001_init_schema.sql`

## Data Processing Documentation

This section documents exactly how `src/fetch_diavgeia.py` handles data from Diavgeia and writes output to `data/2026_diavgeia.csv`.

### 1) Ingestion and incremental behavior

- Data source endpoint: `https://diavgeia.gov.gr/luminapi/api/search`
- Query terms are controlled by `KEYWORDS`.
- Pagination is used (`PAGE_SIZE=100`).
- Incremental cutoff comes from `state/state.json` key `last_fetch`.
- If `state/state.json` does not exist:
  - The script tries to derive the latest timestamp from `data/2026_diavgeia.csv`.
  - If no CSV exists, it fetches all available data.
- After a successful run with new records, `last_fetch` is updated to the maximum fetched `submissionTimestamp`.

### 2) Data enrichment pipeline

Each fetched batch is converted into a dataframe and enriched before save.
PDF download/parse during fetch is controlled by `DOWNLOAD_DIAVGEIA_PDFS`:
- default (`0`): skip PDF download/parse in `fetch_diavgeia.py`
- set to `1`: download/parse PDFs and embed text/status columns in fetched rows

Main enrichments:
- `org`: extracted from `organization.label`
- `org_type`, `org_name_clean`: derived by organization classification
- `decisionType`: converted to label-only string
- `thematicCategories`: converted to list of label-only strings
- `subject_has_anatrop_or_anaklis` (`True/False`): derived boolean flag from `subject`
  - `True` when subject contains `ανατροπ*` or `ανακλησ*` (accent-insensitive)
- `subject_has_budget_balance_report_terms` (`True/False`): derived boolean flag from `subject`
  - `True` when subject contains `προϋπολογισμ*`, `ισολογισμ*`, or `απολογισμ*` (accent-insensitive)
- `org_name_clean` exclusion list (dataset scope cleanup)
  - incoming rows whose normalized `org_name_clean` matches a configured blacklist are rejected
  - collection applies exclusions and normalization only to new rows, before appending them
  - historical CSV rows retain their stored values; historical cleanup is a one-time maintenance operation
  - duplicate detection suppresses incoming duplicates without removing historical rows
  - the importer checks exclusions only for candidate ADAs not already present in the database, protecting against reintroducing previously deleted records

CSV updates are written to a temporary file and replaced atomically. The fetch
cutoff advances only after incoming rows have been handled successfully. If an
older run advanced the cutoff beyond the newest saved CSV timestamp, the next
fetch resumes from the CSV timestamp to recover the missing interval. Successful
runs mark their checkpoint so intentionally excluded batches are not replayed.

The script supports both:
- raw API dict/list values
- CSV stringified dict/list values (legacy rows)

### 3) Field parsing helpers

The script uses robust parsing helpers to avoid crashes and inconsistent shapes:

- `extract_org_label(value)`
  - Handles dict payloads from API (`{"label": ...}`).
  - Handles stringified dicts from CSV.

- `parse_structured_value(value)`
  - Tries parsing dict/list represented as strings.
  - Supports both Python-literal style and JSON style.

- `extract_label(value)`
  - Normalizes single label fields (used by `decisionType`).

- `extract_labels_list(value)`
  - Normalizes list-like fields (used by `thematicCategories`).
  - Deduplicates while preserving original order.

### 4) Organization classification logic

Classification is prefix-based and order-sensitive (`ORG_PREFIXES`).

Important safeguards:
- Prefixes are matched as **whole tokens**, not partial words.
  - This prevents bad truncation like `ΔΗΜΟΤΙΚΟ -> ΤΙΚΟ`.
- A special typo rule handles forms like `ΔΗΜΟ ΑΡΓΟΥΣ` without incorrectly matching `ΔΗΜΟΤΙΚΟ ...`.

Current explicit categories include:
- `ΑΠΟΚΕΝΤΡΩΜΕΝΗ ΔΙΟΙΚΗΣΗ`
- `ΠΕΡΙΦΕΡΕΙΑΚΟ ΤΑΜΕΙΟ ΑΝΑΠΤΥΞΗΣ`
- `ΚΕΝΤΡΟ ΚΟΙΝΩΝΙΚΗΣ ΠΡΟΝΟΙΑΣ ΠΕΡΙΦΕΡΕΙΑΣ`
- `ΣΥΝΔΕΣΜΟΣ ΔΗΜΩΝ`
- `ΔΗΜΟΤΙΚΟ ΛΙΜΕΝΙΚΟ ΤΑΜΕΙΟ`
- `ΔΗΜΟΤΙΚΟ ΒΡΕΦΟΚΟΜΕΙΟ`
- `ΔΗΜΟΤΙΚΟ ΠΕΡΙΦΕΡΕΙΑΚΟ ΘΕΑΤΡΟ`
- `ΔΗΜΟΤΙΚΗ ΕΠΙΧΕΙΡΗΣΗ`
- `ΠΕΡΙΦΕΡΕΙΑ`
- `ΥΠΟΥΡΓΕΙΟ`
- `ΔΗΜΟΣ`
- fallback: `ΑΛΛΟΣ ΦΟΡΕΑΣ`

### 5) Name normalization rules

After classification:
- text is converted to uppercase
- accents/diacritics are removed

Type-specific rules:

- For `ΣΥΝΔΕΣΜΟΣ ΔΗΜΩΝ`:
  - removes leading boilerplate:
    - `ΓΙΑ ΤΗΝ ...`
    - `ΚΑΙ ΚΟΙΝΟΤΗΤΩΝ ΓΙΑ ΤΗΝ ...`

- For `ΥΠΟΥΡΓΕΙΟ`:
  - applies conservative canonical mappings for known historical variants
  - example:
    - `ΠΕΡΙΒΑΛΛΟΝΤΟΣ, ΕΝΕΡΓΕΙΑΣ ΚΑΙ ΚΛΙΜΑΤΙΚΗΣ ΑΛΛΑΓΗΣ` -> `ΠΕΡΙΒΑΛΛΟΝΤΟΣ ΚΑΙ ΕΝΕΡΓΕΙΑΣ`
    - `ΥΠΟΔΟΜΩΝ, ΜΕΤΑΦΟΡΩΝ ΚΑΙ ΔΙΚΤΥΩΝ` -> `ΥΠΟΔΟΜΩΝ ΚΑΙ ΜΕΤΑΦΟΡΩΝ`
    - `ΕΣΩΤΕΡΙΚΩΝ ΚΑΙ ΔΙΟΙΚΗΤΙΚΗΣ ΑΝΑΣΥΓΚΡΟΤΗΣΗΣ` -> `ΕΣΩΤΕΡΙΚΩΝ`
    - `ΠΑΙΔΕΙΑΣ, ΕΡΕΥΝΑΣ ΚΑΙ ΘΡΗΣΚΕΥΜΑΤΩΝ` -> `ΠΑΙΔΕΙΑΣ ΚΑΙ ΘΡΗΣΚΕΥΜΑΤΩΝ`

### 6) Legacy correction behavior

When appending new data:
- existing CSV rows are re-normalized, not just new rows
- this ensures old formatting/classification issues are corrected over time
- deduplication is then applied (`drop_duplicates`)

### 7) Run logging

Each run appends one row to `logs/fetch_runs.csv` with:
- `run_started_at_athens`
- `fetched_records`
- `rows_added`
- `csv_updated`
- `success`
- `error` (boolean; `False` on success, `True` on failure)
- `error_message` (`NONE` on success)

### 8) Operational notes

- GitHub Action commits updated artifacts:
  - `data/2026_diavgeia.csv`
  - `state/state.json`
  - `logs/fetch_runs.csv`
- Fetch logs may report API totals larger than CSV additions because excluded organizations are skipped after retrieval.
- Schedule is `03:00 UTC` daily.
- If fetch fails, run log is still persisted and workflow is marked failed.

### 9) Decision-Type `decisions/view` enrichment formats (detailed)

For selected `decisionType` values, `src/fetch_diavgeia.py` performs an extra API call to:

- `https://diavgeia.gov.gr/luminapi/api/decisions/view/{ada}`

The response contains a `meta` field (list of one-key dictionaries). The script flattens that list and extracts type-specific fields into dedicated CSV columns.

Important storage note:
- In memory, many extracted values are Python lists/dicts.
- In `data/2026_diavgeia.csv`, they are stored as stringified values (because CSV has no native nested types).

Quick summary table:

| `decisionType` | Column prefix | Main extracted entities |
|---|---|---|
| `ΕΓΚΡΙΣΗ ΔΑΠΑΝΗΣ` | `spending_*` | signers + contractors (AFM, name, amount, currency) |
| `ΑΝΑΛΗΨΗ ΥΠΟΧΡΕΩΣΗΣ` | `commitment_*` | signers + fiscal/budget fields + `Ποσό και ΚΑΕ/ΑΛΕ` lines |
| `ΑΝΑΘΕΣΗ ΕΡΓΩΝ / ΠΡΟΜΗΘΕΙΩΝ / ΥΠΗΡΕΣΙΩΝ / ΜΕΛΕΤΩΝ` | `direct_*` | signers + persons (AFM/name) + amount + references |
| `ΟΡΙΣΤΙΚΟΠΟΙΗΣΗ ΠΛΗΡΩΜΗΣ` | `payment_*` | signers + beneficiaries (AFM/name/value) + references |

#### A) `ΕΓΚΡΙΣΗ ΔΑΠΑΝΗΣ` (Spending approval)

Relevant `meta` keys used:
- `Υπογράφοντες`
- `Στοιχεία αναδόχων` (list)
  - each item may include:
    - `ΑΦΜ / Επωνυμία` -> `{ΑΦΜ, Επωνυμία, ...}`
    - `Ποσό δαπάνης` -> `{Αξία, Νόμισμα}`

Collected columns:
- `spending_signers`: list from `Υπογράφοντες`
- `spending_contractors_afm`: list of contractor AFM values
- `spending_contractors_name`: list of contractor names (`Επωνυμία`)
- `spending_contractors_value`: list of expense amounts (`Αξία`)
- `spending_contractors_currency`: list of currencies (`Νόμισμα`)
- `spending_contractors_count`: number of contractor rows extracted
- `spending_contractors_details`: list of dicts with `{ΑΦΜ, Επωνυμία, Αξία, Νόμισμα}`

Status / audit columns:
- `spending_enrichment_status`: `ok`, `error`, or `skip_missing_ada`
- `spending_enrichment_error`: error text when status is `error`

#### B) `ΑΝΑΛΗΨΗ ΥΠΟΧΡΕΩΣΗΣ` (Commitment / obligation assumption)

Relevant `meta` keys used:
- `Υπογράφοντες`
- `Οικονομικό Έτος`
- `Κατηγορία Προϋπολογισμού`
- `Συνολικό ποσό` (fallback when `Ποσό και ΚΑΕ/ΑΛΕ` is empty)
- `Ποσό και ΚΑΕ/ΑΛΕ` (list)
  - each item may include:
    - `ΑΦΜ / Επωνυμία`
    - `Αριθμός ΚΑΕ/ΑΛΕ`
    - `Ποσό με ΦΠΑ`
    - `Υπόλοιπο διαθέσιμης πίστωσης`
    - `Υπόλοιπο ΚΑΕ/ΑΛΕ`

Collected columns:
- `commitment_signers`: list from `Υπογράφοντες`
- `commitment_fiscal_year`: `Οικονομικό Έτος`
- `commitment_budget_category`: `Κατηγορία Προϋπολογισμού`
- `commitment_counterparty`: list from `ΑΦΜ / Επωνυμία` (one per line in `Ποσό και ΚΑΕ/ΑΛΕ`)
- `commitment_amount_with_vat`: list of `Ποσό με ΦΠΑ`
- `commitment_remaining_available_credit`: list of `Υπόλοιπο διαθέσιμης πίστωσης`
- `commitment_kae_ale_number`: list of `Αριθμός ΚΑΕ/ΑΛΕ`
- `commitment_remaining_kae_ale`: list of `Υπόλοιπο ΚΑΕ/ΑΛΕ`
- `commitment_lines_count`: number of rows in `Ποσό και ΚΑΕ/ΑΛΕ`
- `commitment_lines_details`: list of dicts preserving all extracted row-level fields

Status / audit columns:
- `commitment_enrichment_status`: `ok`, `error`, or `skip_missing_ada`
- `commitment_enrichment_error`: error text when status is `error`

#### C) `ΑΝΑΘΕΣΗ ΕΡΓΩΝ / ΠΡΟΜΗΘΕΙΩΝ / ΥΠΗΡΕΣΙΩΝ / ΜΕΛΕΤΩΝ` (Direct assignment)

Relevant `meta` keys used:
- `Υπογράφοντες`
- `ΑΦΜ / Επωνυμία προσώπου / προσώπων` (list)
  - each item may include `ΑΦΜ`, `Επωνυμία`
- `Ποσό` -> `{Αξία, Νόμισμα}` (currently only `Αξία` is stored)
- `Σχετ. Ανάληψη υποχρέωσης`
- `Δείτε επίσης και ..`

Collected columns (requested `direct_*` naming):
- `direct_signers`: list from `Υπογράφοντες`
- `direct_afm`: list of AFM values
- `direct_name`: list of names (`Επωνυμία`)
- `direct_value`: amount value from `Ποσό -> Αξία`
- `direct_related_commitment`: `Σχετ. Ανάληψη υποχρέωσης`
- `direct_see_also`: `Δείτε επίσης και ..`

Helper columns:
- `direct_people_count`: number of persons in `ΑΦΜ / Επωνυμία προσώπου / προσώπων`
- `direct_people_details`: list of dicts with `{ΑΦΜ, Επωνυμία}`
- `direct_enrichment_status`
- `direct_enrichment_error`

#### D) `ΟΡΙΣΤΙΚΟΠΟΙΗΣΗ ΠΛΗΡΩΜΗΣ` (Payment finalization)

Relevant `meta` keys used:
- `Υπογράφοντες`
- `Στοιχεία δικαιούχων` (list)
  - each item may include:
    - `ΑΦΜ / Επωνυμία` -> `{ΑΦΜ, Επωνυμία, ...}`
    - `Ποσό δαπάνης` -> `{Αξία, Νόμισμα}`
- `Σχετ. Ανάληψη Υποχρέωσης/Έγκριση Δαπάνης`
- `Δείτε επίσης και ..`

Collected columns:
- `payment_signers`: list from `Υπογράφοντες`
- `payment_beneficiary_afm`: list of beneficiary AFM values
- `payment_beneficiary_name`: list of beneficiary names (`Επωνυμία`)
- `payment_value`: list of beneficiary expense amounts (`Αξία`)
- `payment_related_commitment_or_spending`: `Σχετ. Ανάληψη Υποχρέωσης/Έγκριση Δαπάνης`
- `payment_see_also`: `Δείτε επίσης και ..`

Helper columns:
- `payment_beneficiaries_count`: number of beneficiary rows
- `payment_beneficiaries_details`: list of dicts with `{ΑΦΜ, Επωνυμία, Αξία}`
- `payment_enrichment_status`
- `payment_enrichment_error`

#### Enrichment execution behavior

- Decision-type enrichment runs automatically during `fetch_diavgeia.py` for new rows.
- PDF enrichment in `fetch_diavgeia.py` runs only when `DOWNLOAD_DIAVGEIA_PDFS=1`.
- Existing CSV rows can be backfilled from a notebook via:
  - `fetch_diavgeia.backfill_spending_approval_columns(...)`
- Root-level `fetch_diavgeia.py` is a thin wrapper (exports `main` only). For backfill helpers, import from `src/` with `insert(0, ...)` so the root wrapper is not imported first:
  - `python -c "import sys; sys.path.insert(0, 'src'); from fetch_diavgeia import backfill_spending_approval_columns; backfill_spending_approval_columns(...)"`  
- The backfill currently processes all supported types above (despite the legacy function name).
- Progress is printed during enrichment (`[spending]`, `[commitment]`, `[direct]`, `[payment]` start/progress/done lines).

## Procurement DB ingestion (raw KIMDIS + Diavgeia layers)

The web-app now uses `data/raw_procurements.csv` (KIMDIS contracts) as the main procurement dataset.

Raw dataset pipeline:
- collection script: `fetch_kimdis_procurements.py` (wrapper) / `src/fetch_kimdis_procurements.py`
- source API: `https://cerpp.eprocurement.gov.gr/khmdhs-opendata/contract`
- output files:
  - `data/raw_items_backup.json` (single raw backup — primary + secondary items in one flat list)
  - `data/raw_procurements.csv` (filtered, deduplicated tabular dataset)
- DB table: `public.raw_procurements`

Run raw collection manually:

```bash
python fetch_kimdis_procurements.py
```

Incremental behavior (Diavgeia-style):
- uses `state/kimdis_state.json` with `last_fetch`
- if state is missing, derives last fetch from max `submissionDate` in `data/raw_procurements.csv`
- fetches from the effective start date forward and then merges with existing CSV using dedupe
- use `--full-refresh` to ignore state and refetch the whole window
- CSV merge dedupe strategy is full-row dedupe after normalizing list/dict values to stable JSON strings
- contract-chain dedupe is not written back to the raw CSV
- instead, it is applied at DB ingest / reporting time using `prevReferenceNo` and `nextRefNo`

Rebuild CSV from existing backup only (no API call):

```bash
python fetch_kimdis_procurements.py --from-backup
```

Force a full refetch:

```bash
python fetch_kimdis_procurements.py --full-refresh --start-date 2024-01-01
```

KIMDIS fetch flags:
- `--request-wait-seconds <float>`: wait between API requests (default `1.0`)
- `--retry-sleep-seconds <int>`: base retry sleep in seconds for backoff (default `5`)
- `--request-timeout <int>`: HTTP timeout per request in seconds (default `60`)
- `--max-window-days <int>`: date span per API window (default `180`)
- `--state-file <path>`: incremental state file path (default `state/kimdis_state.json`)
- `--backup-json <path>`: primary raw API backup JSON path (default `data/raw_items_backup.json`)
- `--output-csv <path>`: output CSV path (default `data/raw_procurements.csv`)
- `--log-csv <path>`: run log CSV path

### Secondary CPV fetch (title-keyword filter)

Some fire-protection contracts use general-purpose CPV codes (roads, waterworks, drainage)
rather than dedicated fire-protection codes. A second API pass fetches these contracts and
keeps only those whose title contains a fire-protection keyword.

Constants in `src/fetch_kimdis_procurements.py`:

```python
SECONDARY_CPVS = {
    "45233141-9": "Συντήρηση οδών",
    "45240000-1": "Κατασκευαστικές εργασίες για υδατικά έργα",
    "45232152-2": "Έργα αντιπλημμυρικής / αποχετευτικής υποδομής",
}
SECONDARY_TITLE_KEYWORDS = ["πυροπροστασ"]
```

Behavior:
- the secondary collector uses the same date window / incremental state as the primary
- title matching is done post-fetch (`is_excluded` checks `normalize_string(title)`)
- secondary items are tagged `_src="secondary"` in the raw backup so they survive round-trips
- primary and secondary items are stored in a single flat list in `data/raw_items_backup.json`
- on `--from-backup`, items are split by the `_src` tag to restore proper per-collector filtering
- primary and secondary DataFrames are concatenated then deduplicated (full-row dedupe
  after normalizing list/dict cells to stable JSON) before writing `data/raw_procurements.csv`

Examples:

```bash
# Full refresh with default 1s per-request wait
python fetch_kimdis_procurements.py --full-refresh --start-date 2024-01-01

# Slower request pace + longer timeout
python fetch_kimdis_procurements.py --full-refresh --start-date 2024-01-01 --request-wait-seconds 2 --request-timeout 120
```

Ingest raw CSV into Supabase:

```bash
python ingest/ingest_raw_procurements.py
```

Dry-run parse check (no DB write):

```bash
python ingest/ingest_raw_procurements.py --dry-run
```

Run `locate_work` updates for newly ingested eligible procurements:

```bash
python src/run_locate_work_updates.py
```

Recovery-only mode for contracts that are missing rows in `public.works` even if they already exist in the state file:

```bash
python src/run_locate_work_updates.py --reprocess-missing-works
python src/run_locate_work_updates.py --reprocess-missing-works --limit 20
```

Force rerun specific reference numbers, bypassing the state file and candidate-selection query:

```bash
python src/run_locate_work_updates.py --reference-number 26SYMV018515731
python src/run_locate_work_updates.py --reference-number 26SYMV018515731 --reference-number 26SYMV018537881
python src/run_locate_work_updates.py --reference-number "26SYMV018515731,26SYMV018537881"
```

Diavgeia procurement tables are still kept for future extensions.

### KIMDIS contract-chain handling (`prevReferenceNo`, `nextRefNo`)

The raw KIMDIS CSV may contain contract chains where an older contract is amended, extended, or superseded by a newer contract with a new `referenceNumber`.

Rules used by the ingest / app layer:
- keep the raw CSV unchanged for auditability
- zero `payment.amount_without_vat` for superseded contracts
- exclude superseded contracts from frontend counts / lists
- excluded-keyword matching is token-prefix based: a keyword must match the start of a word/token
  (for example `ΕΠΑΛ` matches `ΕΠΑΛ`, but not `Δ.Ε. ΠΑΛΑΙΡΟΥ` or `σε παλιά`)

A contract is treated as superseded when:
- its `referenceNumber` appears as another row's `prevReferenceNo`
- or the row itself has non-empty `nextRefNo`

Effect:
- only the terminal contract in the chain keeps monetary weight
- older links remain visible in raw source data but do not inflate totals or `contract_count`

The web-app procurement layer now uses a two-table model:

- `public.procurement_decisions`: one row per `ADA` (header-level metadata)
- `public.procurement_decision_lines`: multiple rows per `ADA` (amounts / counterparties / line details)

Why:
- some Diavgeia decisions contain multiple amounts and/or multiple beneficiaries/contractors
- keeping only one `amount_eur`/contractor per `ADA` loses detail

### Migrations to run in Supabase

Run these in `SQL Editor` (once per database):

1. `sql/004_procurement_subject_flags.sql`
   - adds subject-derived boolean flags to `procurement_decisions`
2. `sql/005_procurement_decision_lines.sql`
   - creates line-level table `procurement_decision_lines`
3. `sql/006_org_municipality_coverage.sql`
   - creates `org_municipality_coverage` (org -> all municipalities covered)
4. `sql/007_raw_procurements.sql`
   - creates `raw_procurements` (main KIMDIS raw contracts table)
5. `sql/008_raw_procurements_views.sql`
   - creates `v_raw_procurements_municipality` (frontend-friendly municipality-linked raw procurements view)
6. `sql/009_raw_procurements_hero_stats_fn.sql`
   - creates RPC function `get_raw_procurements_hero_stats(p_year_main, p_year_prev1, p_year_prev2, p_as_of_date)`
   - returns YTD hero KPIs (total spend, top contract type, top CPV) for the homepage
   - the YTD window uses `LEAST(DAY(as_of_date), last_day_of_month_in_year)` to compare the same
     calendar period fairly across leap and non-leap years
7. `sql/010_raw_procurements_cumulative_curve_fn.sql`
   - creates RPC function `get_raw_procurements_cumulative_curve(p_as_of_date, p_year_main, p_year_start)`
   - generates one data point per day per year from `p_year_start` to `p_year_main` using `generate_series`
   - current year (`p_year_main`) stops at `LEAST(MAX(data_date), p_as_of_date)`; prior years run to 31 Dec
   - single call from the frontend returns all series; no duplicate year rows (UNION deduplication in CTE)

### Procurement ingest commands

From the project root:

```bash
python ingest/ingest_raw_procurements.py
python ingest/ingest_procurement.py
python ingest/ingest_procurement_lines.py
python ingest/ingest_org_municipality_coverage.py
```

ERD procurement ingest used by the web app:

```bash
python ingest/stage2_load_erd.py --tables region,municipality,organization,diavgeia_document_type,procurement,cpv,diavgeia,payment,diavgeia_procurement,beneficiary
```

Restore/recovery mode for KIMDIS procurement rows that should be loaded from the current
`data/raw_procurements.csv` without running the destructive excluded-keyword prune:

```bash
python ingest/stage2_load_erd.py \
  --tables procurement,cpv,payment,diavgeia_procurement,beneficiary \
  --skip-beneficiary-gemi \
  --skip-prune-excluded-procurements
```

Behavior:
- `ingest_raw_procurements.py` truncates + reloads `public.raw_procurements` from `data/raw_procurements.csv`
- `stage2_load_erd.py` loads `data/raw_procurements.csv` into `public.procurement` incrementally;
  existing identities are skipped by default and rows missing from the CSV are not deleted
- by default, `stage2_load_erd.py` prunes `public.procurement` rows that match excluded keywords
  after payment upsert; `--skip-prune-excluded-procurements` disables only that final delete step
- `stage2_load_erd.py` reads `data/2026_diavgeia.csv` and inserts a new ADA into `public.diavgeia`
  only when `src/filter_relevance.py` saved `is_relevant == True` and no exclusion applies,
  or when it saved `False` but the ADA is tied to a contract already in the database
  (subject/PDF cites the ADAM or the contract PDF cites the ADA; PDFs are read beforehand by
  `scripts/scan_diavgeia_contract_candidates.py` into `state/diavgeia_candidate_contract_refs.csv`);
  new ADAs without a saved decision are skipped until a later run, and ADAs already in the
  database are preserved without a second check
- `ingest_procurement.py` loads header-level rows from `data/2026_diavgeia_filtered.csv`
- `ingest_procurement_lines.py` expands line-level detail from:
  - `spending_contractors_details`
  - `payment_beneficiaries_details`
  - `commitment_lines_details` (with fallback from `commitment_*` columns when line details are missing)
  - `direct_people_details` + `direct_value`
- `ingest_org_municipality_coverage.py` loads `data/mappings/org_to_municipality_coverage.csv`
  into `public.org_municipality_coverage` (truncate + reload)

### Org coverage mapping (many-to-many org -> municipality)

The project now keeps a dedicated coverage mapping for organizations that affect
multiple municipalities (e.g. regions, decentralized administrations, syndicates,
development organizations, national bodies).

- Source CSV: `data/mappings/org_to_municipality_coverage.csv`
- DB table: `public.org_municipality_coverage`

This is different from `data/mappings/org_to_municipality.csv`:
- `org_to_municipality.csv` is a header-level / best single-match mapping
- `org_to_municipality_coverage.csv` stores full coverage (one org -> many municipalities)

Coverage rows are built from:
- deterministic hierarchy rules (`ΠΕΡΙΦΕΡΕΙΑ`, `ΑΠΟΚΕΝΤΡΩΜΕΝΗ ΔΙΟΙΚΗΣΗ`, etc.)
- local region reference (`data/mappings/region_to_municipalities.csv`)
- manual municipality lists for special cases
- national-level whole-country expansion (`["*"]`)
- fallback to single `municipality_id` when available in `org_to_municipality.csv`

Mapping review workflow note:
- temporary/manual review CSVs (for example `raw_unmapped_orgs_review*.csv`, `admin_codes_reference.csv`) should be moved to `data/mappings/archived/` after use
- `data/mappings/archived/` is ignored by git and is intended for local helper artifacts only

Important note for direct assignments:
- if one direct assignment has multiple persons but one total amount, the amount is placed only on the first line row to avoid double-counting in aggregates

### Frontend amount behavior (municipality procurement panel)

The frontend (`MunicipalityPanel`) now aggregates procurement amounts per `ADA` from `procurement_decision_lines` and uses that total in the UI.

- header rows still come from `procurement_decisions`
- amounts are summed from line rows when available
- fallback to `procurement_decisions.amount_eur` is used only when no line rows exist

### When you change the filtered dataset scope (example: keep only 2024+)

`ingest_procurement.py` uses UPSERT and does not delete older rows automatically.

If you shrink `data/2026_diavgeia_filtered.csv` (for example to `issueDate >= 2024`), first clear both procurement tables in Supabase, then re-ingest:

```sql
TRUNCATE TABLE
  public.procurement_decision_lines,
  public.procurement_decisions
RESTART IDENTITY;
```

Then rerun:

```bash
python ingest/ingest_procurement.py
python ingest/ingest_procurement_lines.py
python ingest/ingest_org_municipality_coverage.py
```

## Dataset scope note (local files)

- `data/2026_diavgeia.csv` currently stores only records with `issueDate >= 2024`
- `data/2026_diavgeia_filtered.csv` is also kept at `issueDate >= 2024`
- a local archival copy of the full raw range was saved as `data/2026_diavgeia_from_2009.csv` (ignored in git)

## Web app (`app/`)

A React + Vite + Supabase frontend in `app/`.

### Dynamic year system

Years are never hardcoded in the frontend:

```ts
const YEAR_START = 2024          // first year in the dataset
const currentYear = new Date().getFullYear()   // e.g. 2026, 2027, …
const chartYears = Array.from(                 // [2024, 2025, 2026, …]
  { length: currentYear - YEAR_START + 1 },
  (_, i) => YEAR_START + i
)
```

The chart automatically gains a new series each January 1st without code changes.

Chart line styles are indexed from newest year (`CHART_YEAR_STYLES[0]` = bold black) to
oldest year (faded grey). Any number of years share the most-faded style.

### Supabase RPC calls from the homepage

The homepage uses server-side RPCs for frontend-ready datasets instead of shipping raw tables to the browser. Key homepage calls include:

| Function | Purpose |
|---|---|
| `get_hero_section_data` | Hero KPIs and cumulative spending chart inputs |
| `get_homepage_funding` | Fire-protection funding summary |
| `get_latest_contract_cards` | Recent KIMDIS contract cards |
| `get_diavgeia_page` | Recent Diavgeia decisions and Diavgeia page results |
| `get_news_ticker_articles` | NewsTicker article selection and active-fire matching |

Homepage RPC results use the shared `app/src/lib/homepageRpcCache.ts` cache/retry/stale fallback helper where appropriate. Realtime events are used for live surfaces such as current fires and news ticker updates.

### Pages

- `/` — Homepage: fire ticker + news ticker + hero KPIs + cumulative spending chart + municipality panel
- `/contracts` — Contract browser (`app/src/pages/ContractsPage.tsx`)
