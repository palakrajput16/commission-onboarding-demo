# New customer, messy data

A small demo of customer onboarding for sales compensation: three fictional customers send deals in three formats, one config-driven PySpark pipeline cleans them and produces commission payouts.

All data is synthetic and the faults are planted on purpose. This is an independent student project, not affiliated with or using data from any company.

## Flow
CSV / Excel / API  ->  drift check  ->  common schema  ->  validation and quarantine  ->  payouts

## Run it (Python 3.10 to 3.12, Java 17)
    pip install -r requirements.txt
    python -m pytest
    python -m pipeline.run

Outputs land in `out/`.

## Results on the synthetic data
| Customer | Format | Input | Paid on | Quarantined | Not closed |
|---|---|---|---|---|---|
| acme | CSV | 201 | 170 | 5 | 26 |
| globex | Excel | 201 | 175 | 5 | 21 |
| initech | JSON API | 201 | 174 | 5 | 22 |

Every input row is accounted for, or the run stops.

## Adding a customer
Add a file in `configs/` with the source, column mapping, date format and plan. A new source type needs a reader in `pipeline/ingest.py`.

## Design choices
- Bad rows are kept with a reason, never silently dropped.
- A missing or renamed column stops the run, because guessing could pay someone wrongly.
- Money is read as decimal, and the accelerator applies only to sales above quota.
- Only the first failing reason is recorded per row.

## Limits
One quarter, one currency, no split credit, clawbacks or mid-quarter plan changes. Files are read with pandas, so it is not built for big volumes yet. Validation runs only on closed deals.
