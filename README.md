# New customer, messy data

A small demo of customer onboarding for sales compensation. Three fictional customers send deals in three formats, and one config-driven PySpark pipeline cleans them and calculates commission payouts.

All data is synthetic and the faults are planted on purpose. This is an independent student project, not affiliated with or using data from any company.

## Flow

```mermaid
flowchart LR
    A[CSV / Excel / JSON API] --> B[Schema drift check]
    B --> C[Common schema]
    C --> D{Validation}
    D -->|valid| E[Commission payouts]
    D -->|invalid| F[Quarantine with reason]
    D -->|not closed| G[Counted, not paid]
```

## Run it

You need Python 3.10 to 3.12 and Java 17.

```bash
pip install -r requirements.txt
python -m pytest
python -m pipeline.run
```

Payout files, quarantine files and a summary land in `out/`.

On Databricks Free Edition, add this repo as a Git folder, open `notebooks/databricks_run.py`, attach serverless compute and run all. The notebook reads the JSON file directly instead of calling the local mock API.

## Results

| Customer | Format | Input | Paid on | Quarantined | Not closed |
|---|---|---:|---:|---:|---:|
| Acme | CSV | 201 | 170 | 5 | 26 |
| Globex | Excel | 201 | 175 | 5 | 21 |
| Initech | JSON API | 201 | 174 | 5 | 22 |

Verified locally on Windows, in GitHub Actions on Ubuntu and on Databricks Free Edition.

## Project layout

| Path | What it holds |
|---|---|
| `configs/` | Source, column mapping, date format and plan for each customer |
| `pipeline/` | Ingestion, validation, commission logic and the runner |
| `scripts/` | Synthetic data generator and mock API |
| `tests/` | Fault detection, accelerator maths and schema drift |
| `notebooks/` | Databricks entry point |
| `QUESTIONS.md` | What I would ask a real customer before building this |

## Design choices

- Bad closed deals are kept with a reason, never silently dropped.
- A missing or renamed column stops the run, because guessing could pay someone wrongly.
- Money is read as decimal, and the accelerator applies only to sales above quota.
- Every input row must be accounted for, or the run stops.

## Adding a customer

Add a file in `configs/`. A new source type also needs a reader in `pipeline/ingest.py`.

## Known limits

- Deals are not checked against the quarter's start and end dates.
- Status must match exactly, so a typo is counted as not closed.
- For duplicate deal IDs, the first row is kept even if the amounts differ.
- A run does not stop when many rows are quarantined.
- Only the first failing reason is recorded for each row.
- One currency, no split credit, clawbacks or mid-quarter plan changes.
- Files are read with pandas, so this is not built for large volumes.
