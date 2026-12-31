# Health Insurance — End-to-End Databricks Batch Project

An independent data engineering portfolio project implementing a metadata-driven, end-to-end batch pipeline using Databricks, PySpark, SQL, Delta Lake, Unity Catalog and Lakeflow Jobs.

The source is a **synthetic life insurance policy and premium transaction dataset**. The project demonstrates full and incremental processing, Medallion Architecture, dimensional modelling, schema evolution, dynamic orchestration and operational recovery. It is not an official implementation for any insurance company.

**Execution status (17 December 2026):** Full load and all ten incremental batches executed successfully, with the final scheduled run reported successful on 16 December. Manual reconciliation and data-quality checks were completed through batch 08 on 15 December. The final two batches were accepted on reported job success without repeating the manual SQL checks. The implementation is complete; final documentation updates and merge into `main` remain pending.

## 1. Project objectives

- Extract CSV files dynamically from GitHub and ingest them into a Unity Catalog Volume.
- Preserve source records in Bronze, validate and deduplicate them in Silver, and maintain analytical tables in Gold.
- Support initial full load and sequential incremental loads using Delta MERGE and schema evolution.
- Maintain SCD Type 1 and Type 2 dimensions, a transaction-level fact table and six business KPI tables.
- Automate execution using scheduled and file-arrival triggers, conditional tasks and a dynamic For Each loop.
- Track successful files and a monotonic watermark, and support targeted repair of failed tasks.

## 2. Technology stack

| Component | Technology |
| --- | --- |
| Source | GitHub Contents API, CSV |
| Storage and governance | Unity Catalog Volume, managed Delta tables |
| Processing | Databricks Serverless compute, Python, PySpark, Spark SQL |
| Architecture | Bronze, Silver and Gold (Medallion Architecture) |
| Orchestration | Lakeflow Jobs |
| Validation | Notebook checks and Databricks SQL Editor |
| Version control | Git, GitHub, feature branches and pull requests |

## 3. Dataset and environment

- Dataset repository: [data_engineering_practice](https://github.com/tejakumar221/data_engineering_practice), `main` branch, `life_insurance_policies/` folder.
- Project repository: [data_engineering_projects](https://github.com/tejakumar221/data_engineering_projects).
- Project path: `projects/aviva_life_insurance/`.
- Feature branch: `feature/aviva-life-insurance`.

| Dataset | Files | Raw records |
| --- | ---: | ---: |
| Full load | 1 | 28,100 |
| Incremental loads | 10 | 45,100 (4,510 per file) |
| Total dataset | 11 | 73,200 |

The initial source schema has 24 columns. The dataset contains policy, policyholder, agent, coverage and payment transaction information. The business-rule, KPI and schema documents stay in the dataset repository; only CSV files are ingested.

**Unity Catalog configuration**

| Resource | Name |
| --- | --- |
| Catalog | `projects` |
| Schema | `aviva_life_insurance` |
| Volume | `incoming_files` |
| Source path | `/Volumes/projects/aviva_life_insurance/incoming_files/source/` |

## 4. End-to-end architecture

```mermaid
flowchart TD
    GH[GitHub CSV files] --> J1[Job 1: Scheduled extraction]
    J1 --> V[Unity Catalog Source Volume]
    V --> J2[Job 2: File-arrival orchestration]
    J2 --> D[Discover pending files]
    D --> C{Full load required?}
    C -->|Yes| F[Invoke Job 3: FULL]
    C -->|No| E[For Each pending incremental file]
    F --> E
    E --> I[Invoke Job 3: INCREMENTAL]
    F --> B[Bronze: COPY INTO]
    I --> B
    B --> S[Silver: validation and SCD1]
    S --> P[Four Gold dimensions]
    P --> T[Transaction fact table]
    T --> K[Six Gold KPI tables]
    K --> W[Watermark and file SUCCESS]
```

Job 3 is a reusable per-file job. The diagram shows its common downstream processing for both load types. Job 2 waits for the required full load before processing incremental files and runs the incremental loop with concurrency 1.

## 5. Medallion Architecture

| Layer | Implementation |
| --- | --- |
| Bronze | `life_insurance_policies_bronze`: COPY INTO, raw records with source filename, batch ID, ingestion timestamp and row ID. Preserve duplicates and invalid observations for downstream validation. |
| Silver | `life_insurance_policies_silver`: required-field, date, amount and status validation; deduplication by `transaction_id`; Delta MERGE updates only when the incoming `last_updated` is newer. |
| Gold | Four dimensions, one transaction fact table and six refreshed KPI tables. |

### Gold dimensional model

| Table | Business key / grain | Maintenance |
| --- | --- | --- |
| `dim_policy` | `policy_id` | SCD2: policy status, coverage ID/type and premium amount |
| `dim_policyholder` | `policyholder_id` | SCD2: city and state |
| `dim_agent` | `agent_id` | SCD1 |
| `dim_coverage` | `coverage_id` | SCD1 |
| `fact_policy_transactions` | One row per `transaction_id` | MERGE/UPSERT with four dimension surrogate keys |

SCD2 dimensions maintain `effective_start`, `effective_end` and `is_active`, assigning a new surrogate key when a tracked change creates a new version. SCD1 dimensions retain their existing surrogate keys when updated. The current fact implementation resolves dimension keys against current dimension versions at processing time, rather than performing transaction-date historical lookups.

### Gold KPIs

| KPI | Delta table |
| --- | --- |
| Active policy count | `kpi_active_policies` |
| Total premium collected | `kpi_total_premium_collected` |
| Monthly premium collected | `kpi_monthly_premium` |
| Premium by coverage type | `kpi_premium_by_coverage` |
| Premium by branch | `kpi_premium_by_branch` |
| Policies by status | `kpi_policies_by_status` |

## 6. Dynamic orchestration

| Job | Trigger | Responsibility |
| --- | --- | --- |
| `aviva_github_extraction_job` | Daily, 10:00 AM IST (`Asia/Kolkata`) | Discover and download missing CSVs to the Source Volume. |
| `aviva_dynamic_orchestration_job` | File arrival on `source/` | Discover unprocessed files, check initialization, invoke full load if required, and process pending incremental files in order. |
| `aviva_file_processing_job` | Invoked by Job 2 | Process one file using the `load_type` and `file_name` parameters. |

The file-processing job selects the FULL or INCREMENTAL branch. Both paths converge on four parallel dimension tasks using **None failed** as the run condition, followed by Fact, KPI and Watermark tasks. The parent For Each task also uses **None failed** so a skipped full-load branch does not prevent incremental execution. The incremental loop uses concurrency 1.

Start, success and failure email notifications are configured for the extraction and orchestration jobs. Notification receipt was confirmed during Day 1 testing. GitHub commits do not directly start the file-arrival trigger; extraction must publish new files to the Volume.

## 7. Incremental processing and control tables

- `processed_files_control` records successful filenames, batch numbers, timestamps and associated Silver row counts. Discovery skips files already registered as SUCCESS.
- `stage_file` verifies that the previous batch succeeded before loading the next file into Bronze.
- `watermark_table` stores the latest processed `last_updated` timestamp. The watermark is advanced monotonically and SUCCESS is recorded only after downstream tasks complete.
- Silver MERGE compares incoming and target timestamps per transaction, rather than discarding all incoming records older than a global watermark. This supports late-arriving new transaction IDs.
- Failed tasks are inspected and repaired without routinely resetting tables or the watermark. COPY INTO avoids loading previously ingested files with `force=false`.

### Schema evolution

| Batch | Added column | Type | Status as of Dec 17 |
| --- | --- | --- | --- |
| 02 | `autopay_enabled` | BOOLEAN | Verified in Bronze and Silver |
| 04 | `customer_segment` | STRING | Verified in Bronze and Silver |
| 06 | `payment_channel` | STRING | Verified in Bronze and Silver on Dec 14 |
| 08 | `policy_risk_band` | STRING | Verified in Bronze and Silver on Dec 15 |
| 10 | `renewal_flag` | BOOLEAN (planned) | Final batch execution reported successful; column not manually rechecked |

## 8. Project structure

The project contains 12 implementation notebooks, three Lakeflow Jobs and an independent SQL validation asset. The repository structure is:

```text
projects/aviva_life_insurance/
├── notebooks/
│   ├── github_to_source
│   ├── discover_files
│   ├── source_to_bronze_to_silver
│   ├── stage_file
│   ├── incremental_merge
│   ├── dim_policy
│   ├── dim_policyholder
│   ├── dim_agent
│   ├── dim_coverage
│   ├── fact_policy_transactions
│   ├── gold_kpi
│   └── watermark
├── jobs/
│   ├── aviva_github_extraction_job.yml
│   ├── aviva_dynamic_orchestration_job.yml
│   └── aviva_file_processing_job.yml
├── validations/
│   └── final_validation
└── README.md
```

Notebook, job YAML and saved-query file extensions depend on the Databricks Git export format. The job configurations were exported and the initial feature branch was pushed and peer-reviewed on 13 December. The final documentation and validation-query update are being prepared for the closing commit.

## 9. Execution history and validation results (13–16 December 2026)

### Day 1 — Initial execution (13 December)

The scheduled extraction, file-arrival orchestration, full load and four sequential incremental batches succeeded after repairs.

| File | Bronze raw rows | Final status | Successful incremental iteration duration |
| --- | ---: | --- | --- |
| Full load | 28,100 | SUCCESS | — |
| Batch 01 | 4,510 | SUCCESS | 1m 25s |
| Batch 02 | 4,510 | SUCCESS | 2m 08s |
| Batch 03 | 4,510 | SUCCESS | 12m 07s |
| Batch 04 | 4,510 | SUCCESS | 2m 05s |
| **Total** | **46,140** | **5 files succeeded** | |

### Core validation results

| Check | Observed result |
| --- | --- |
| Bronze reconciliation | 46,140 rows; all five file counts matched expected counts |
| Silver uniqueness | 42,093 rows and 42,093 distinct transaction IDs; 0 duplicate or NULL IDs |
| Schema evolution | Two new columns verified in Bronze and Silver |
| Policy dimension | 20,543 versions: 18,148 active and 2,395 historical |
| Policyholder dimension | 8,594 versions: 7,622 active and 972 historical |
| SCD2 key checks | Unique surrogate keys; no business key with an active-version count other than 1 |
| SCD1 and Fact | Embedded notebook checks passed; not separately recounted |
| Watermark | `2026-10-04 20:59:51 UTC`, matched Silver MAX(last_updated) |
| Control table | Five SUCCESS entries; no error messages |

### Gold results

- Total premium collected: **103,767,171.00**.
- Monthly premium results: three months; coverage results: four coverage types; branch results: 80 branches.
- Current policies by status: ACTIVE 17,187; LAPSED 344; SUSPENDED 307; CANCELLED 310. Total 18,148, matching the current policy dimension count.

Five KPI outputs were directly reviewed. The standalone active-policy KPI output was not separately shared; 17,187 is the expected value from the status breakdown. Detailed effective-date and complete KPI reconciliation checks were deferred from the core manual validation.

### Scheduled incremental executions (14–16 December)

The same pipeline processed the remaining incremental files in daily pairs. Batches 05–06 and 07–08 were manually validated using the established SQL checks. For batches 09–10, the project owner reported a successful scheduled execution and elected not to repeat the manual queries.

| Execution date | Files in execution | Cumulative files | Cumulative Bronze rows | Cumulative Silver rows | Evidence |
| --- | --- | ---: | ---: | ---: | --- |
| Dec 13 | Full load + 01–04 | 5 | 46,140 | 42,093 | Manual reconciliation |
| Dec 14 | 05–06 | 7 | 55,160 | 49,185 | Manual reconciliation |
| Dec 15 | 07–08 | 9 | 64,180 | 56,276 | Manual reconciliation |
| Dec 16 | 09–10 | 11 (reported) | 73,200 (expected) | Not rechecked | Successful scheduled execution reported |

Each incremental CSV contains 4,510 source records. Through batch 08, all nine files matched their expected Bronze row counts. Silver contains fewer records because validation, deduplication and updates consolidate source observations into the latest accepted transaction records. The raw dataset total is 73,200 records; this is not a measured final Bronze table count.

On Dec 14, GitHub extraction completed in 37 seconds. The sequential incremental For Each task completed in 5m 05s; batch 05 took 2m 43s and batch 06 took 2m 19s. The processing job screenshots showed successful incremental, dimension, fact, KPI and watermark tasks, with the full-load branch correctly excluded.

### Data quality, schema and dimensional modelling

| Check | Dec 14 (through batch 06) | Dec 15 (through batch 08) |
| --- | ---: | ---: |
| Files registered as SUCCESS | 7 | 9 |
| Silver total records | 49,185 | 56,276 |
| Distinct transaction IDs | 49,185 | 56,276 |
| Duplicate or NULL transaction IDs | 0 | 0 |
| Added columns verified in both layers | 3 | 4 |
| Policy dimension total versions / unique surrogate keys | 24,364 | 28,166 |
| Policy dimension distinct business keys / active versions | 20,739 | 23,326 |
| Policy historical versions | 3,625 | 4,840 |
| Policyholder dimension total versions / unique surrogate keys | 10,152 | 11,669 |
| Policyholder dimension distinct business keys / active versions | 8,731 | 9,789 |
| Policyholder historical versions | 1,421 | 1,880 |
| Watermark (UTC) | 2026-10-06 20:59:56 | 2026-10-08 20:59:48 |
| Watermark equals Silver MAX(last_updated) | Yes | Yes |

The aggregate SCD2 checks passed for both dimensions on both dates: total rows equalled distinct surrogate keys and active plus historical rows; active-row counts equalled distinct business-key counts. These aggregate checks do not independently establish the absence of overlapping effective-date ranges or multiple active versions for every individual key.

On Dec 15, Bronze and Silver each contained 32 columns: 24 original source fields, four ingestion metadata fields and four evolved fields. Their column names, ordinal positions and types matched. The schema validation was improved to query `information_schema.columns` without a hardcoded list of evolved column names, avoiding false missing-column results caused by spelling errors.

### Gold KPI results

| Metric | Dec 14 (through batch 06) | Dec 15 (through batch 08) |
| --- | ---: | ---: |
| Active policies | 19,285 | 21,432 |
| Total premium collected | 121,958,539.00 | 140,604,708.18 |
| August 2026 premium | 14,876,675.00 | 15,148,875.00 |
| September 2026 premium | 70,514,682.20 | 72,059,674.20 |
| October 2026 premium | 36,567,181.80 | 53,396,158.98 |
| ENDOWMENT premium | 30,766,633.32 | 35,125,770.20 |
| ULIP premium | 30,764,834.80 | 35,671,413.42 |
| WHOLE_LIFE premium | 30,201,423.88 | 34,776,055.16 |
| TERM_LIFE premium | 30,225,647.00 | 35,031,469.40 |
| Branches represented | 80 | 80 |
| Policies by status — ACTIVE | 19,285 | 21,432 |
| Policies by status — LAPSED | 512 | 662 |
| Policies by status — SUSPENDED | 483 | 618 |
| Policies by status — CANCELLED | 459 | 614 |
| Total current policies | 20,739 | 23,326 |

All six KPI outputs were reviewed on Dec 14 and Dec 15. Monthly and coverage totals reconcile with the overall premium at two decimal places. The sum of policy-status counts matches the active-version count in `dim_policy`, and the ACTIVE status count matches the standalone active-policy KPI. Premiums are shown to two decimal places; the implementation uses DOUBLE and can display floating-point precision artifacts.

The figures above are the latest manually verified analytical results, not the final batch 10 results. Exact final Silver counts, the final evolved schema, final KPI values and final watermark were not manually rechecked on Dec 16. The final run was accepted on reported job success, not on a new full manual data reconciliation.

## 10. Runtime troubleshooting

| Issue encountered | Resolution |
| --- | --- |
| Full-load COPY INTO type mismatch on `policy_start_date` | Enabled CSV schema inference in COPY INTO. |
| Downstream tasks excluded when the alternative load branch was skipped | Changed the relevant convergence tasks to the **None failed** run condition. |
| Syntax errors in dimension notebooks | Corrected mismatched quotation marks. |
| Incremental COPY INTO mismatch on `payment_date` | Explicitly converted the incoming field to DATE using `try_cast`. |
| Unresolved `source_name` in incremental Bronze filter | Used the actual Bronze metadata field `source_filename`. |
| Undefined `policyholder_merged_records` | Added the missing SCD2 EXPIRE/INSERT staging query. |

All six corrections passed the Day 1 execution. Batch 03's KPI task took unusually long, although its individual KPI statements were reported below three seconds each. A temporary initialization or scheduling delay is plausible; the exact cause was not established. Batch 04 completed normally without changing KPI code.

## 11. Reproduce the project

1. Clone the project repository into a Databricks Git folder and select the project branch.
2. Create or configure the Unity Catalog catalog, schema, Volume and control tables using the implementation notebooks and setup requirements.
3. Configure the dataset API path and appropriate access permissions. Use secure credential handling if authentication is required; do not hardcode secrets.
4. Recreate the three jobs using their exported configuration files. Remap workspace notebook paths and nested Run Job IDs to the target workspace.
5. Configure the scheduled and file-arrival triggers, job parameters, task dependencies and local notification recipients. Initially keep triggers paused while verifying configuration.
6. Release the full-load CSV and incremental files in order. Run extraction and verify the orchestration and control state before enabling unattended operation.
7. Use `validations/final_validation` and the notebook checks to verify the data and processing outcome.

A compatible Databricks environment with Unity Catalog, Serverless compute, external GitHub access and the necessary permissions is required. Job YAMLs may require workspace-specific adjustments; they are not assumed to be directly portable.

## 12. Implementation scope and project closure

The implemented pipeline is batch-only. Historical as-of Fact key lookup, reconstruction of every within-batch SCD2 change, automated FAILED control-row logging, atomic source publishing and fully automated rejection reconciliation are outside the current implementation. Invalid payment dates converted by `try_cast` become NULL in Bronze; the original CSV remains available. Watermark and SUCCESS updates are separate operations, not a single cross-table transaction.

### Project completion and publication status (17 December 2026)

| Milestone | Status |
| --- | --- |
| December 13: full load and batches 01–04 | Succeeded; manually validated |
| December 14: batches 05–06 | Succeeded; manually validated |
| December 15: batches 07–08 | Succeeded; manually validated |
| December 16: batches 09–10 | Scheduled execution reported successful; manual checks not repeated |
| Three job YAML configurations | Exported |
| Initial feature-branch commit and push | Completed on Dec 13 |
| Initial pull request and peer approval | Completed on Dec 13 |
| Final technical portfolio PDF | Prepared on Dec 17 |
| Final README and reusable schema-validation SQL | Documentation update in progress |
| Final commit, push and renewed review if required | Pending |
| Merge into `main` and publication verification | Pending |

The planned batch execution sequence is complete based on the reported final run. Manual data-quality evidence covers the full load and batches 01–08. Successful job execution and complete manual reconciliation are distinct; no unobserved final output statistics are presented as measured results. No additional pipeline reruns or repetitive manual validations are planned for project closure.

The remaining work is version control and publication: save the final README, update the existing validation asset with the reusable schema query, review the changes, commit and push the feature branch, obtain renewed approval if required, and merge into `main` after review.

---

**Author:** Manikanta Mounesh Teja  
**Project type:** Independent data engineering portfolio | Synthetic dataset | Batch processing
