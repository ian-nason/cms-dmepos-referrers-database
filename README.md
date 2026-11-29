# CMS DMEPOS Referring Provider Summary, CY2014–2024

Complete official public CMS files for **all 11 calendar years 2014–2024**, with **4,192,271 stored rows**. Annual tables retain their own schemas and provenance. `referring_provider` is a UNION ALL BY NAME view. This artifact covers only referring provider summary; it does not represent all CMS DMEPOS data. [Official CMS source](https://data.cms.gov/provider-summary-by-type-of-service/medicare-durable-medical-equipment-devices-supplies/medicare-durable-medical-equipment-devices-supplies-by-referring-provider).

These are public Original Medicare fee-for-service aggregates, not Medicare Advantage or patient-level claims. Supplier and referring-provider roles differ. Summary and detail totals need not reconcile because CMS prepares summaries before redacting detail. Counts are not additive unique populations across codes, years, roles, summaries, or detail. Preserve suppression and blanks; do not replace them with zero. Charges, allowed amounts, payments and service units are different measures. Historical revisions and changing beneficiary/chronic-condition schemas require edition-aware analysis.

## Released clients

```python
import datapond
con = datapond.connect('cms-dmepos-referrers')
try:
    con.execute("SET threads=1; SET memory_limit='128MiB'; SET max_temp_directory_size='0B'")
    print(con.execute("SELECT Rfrg_NPI, source_year FROM referring_provider_2024 LIMIT 5").fetchall())
finally:
    con.close()
```

```r
library(datapond)
con <- dp_connect('cms-dmepos-referrers')
tryCatch({
  DBI::dbExecute(con, "SET threads=1")
  DBI::dbExecute(con, "SET memory_limit='128MiB'")
  DBI::dbExecute(con, "SET max_temp_directory_size='0B'")
  print(DBI::dbGetQuery(con, "SELECT Rfrg_NPI, source_year FROM referring_provider_2024 LIMIT 5"))
}, finally=dp_disconnect(con))
```

The examples use released Python 0.1.7 and R 0.1.1. Small results may still involve remote scans; memory settings bound DuckDB buffers, not total process memory. Scope is CY2014–2024 only; 2013 remains unresolved and no CY2025 detailed file is claimed.

| Year | Physical table | Rows |
|---|---|---:|
| 2014 | `referring_provider_2014` | 365352 |
| 2015 | `referring_provider_2015` | 371274 |
| 2016 | `referring_provider_2016` | 376884 |
| 2017 | `referring_provider_2017` | 381443 |
| 2018 | `referring_provider_2018` | 386039 |
| 2019 | `referring_provider_2019` | 389310 |
| 2020 | `referring_provider_2020` | 383488 |
| 2021 | `referring_provider_2021` | 384264 |
| 2022 | `referring_provider_2022` | 385637 |
| 2023 | `referring_provider_2023` | 387352 |
| 2024 | `referring_provider_2024` | 381228 |

Source columns remain VARCHAR; added source_year and source_dataset_id identify the edition. Technical tables `_metadata`, `_columns`, `_source_receipts` and the union view are excluded from the source row/table counts. See [DICTIONARY.md](DICTIONARY.md) for edition-specific CMS definitions.

## Reproducibility and validation

Each `sources/*.csv.gz` decompresses to the complete exact original CMS CSV. Source-lock contains original URL, API ID, raw SHA256/bytes and compressed SHA256/bytes. Validation compares every cell against an independent Python CSV reader, checks fresh CMS API counts and middle-file samples, unique source grain, and preserves all blanks. No source rows were imputed or removed.

The sequential importer compresses during download, retains all sources, uses one thread and 512 MiB bounded spill, and preflights each complete edition with a 5 GiB reserve plus conservative source/database allowances. Sampled disk observations are included; these are not exact filesystem high-water measurements. Rebuild in the documented workspace layout using build.py and the frozen full utilization plan; it never publishes. Resume only validated complete editions and inspect orphan source archives after interruption.

CMS distributions cite U.S. government works. Retain CMS attribution and any third-party HCPCS/CPT description notices. No blanket CC0 claim is made. Only public aggregate files were used.

Other DMEPOS families and unresolved legacy/program files remain separately scoped in BACKLOG.json. The existing Geography & Service release remains unchanged.

Immutable release: https://huggingface.co/datasets/Nason/cms-dmepos-referrers-database/tree/329e201017f6b043b1a011261f163e85d6f9da83
