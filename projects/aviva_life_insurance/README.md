# Health Insurance — End-to-End Databricks Batch Project

An independent data engineering portfolio project implementing a metadata-driven, end-to-end batch pipeline using Databricks, PySpark, SQL, Delta Lake, Unity Catalog and Lakeflow Jobs.

The source is a **synthetic life insurance policy and premium transaction dataset**. The project demonstrates full and incremental processing, Medallion Architecture, dimensional modelling, schema evolution, dynamic orchestration and operational recovery. It is not an official implementation for any insurance company.

**Execution status (13 December 2026):** Full load and incremental batches 01–04 succeeded after targeted repairs. Core data validations passed. Batches 05–10 and final GitHub publication remain pending.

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
| Total planned | 11 | 73,200 |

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

| Batch | Added column | Type | Status as of Dec 13 |
| --- | --- | --- | --- |
| 02 | `autopay_enabled` | BOOLEAN | Verified in Bronze and Silver |
| 04 | `customer_segment` | STRING | Verified in Bronze and Silver |
| 06 | `payment_channel` | STRING | Pending |
| 08 | `policy_risk_band` | STRING | Pending |
| 10 | `renewal_flag` | BOOLEAN | Pending |

## 8. Project structure

The project contains 12 implementation notebooks, three Lakeflow Jobs and an independent SQL validation query. The intended publication structure is:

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

Notebook and saved-query file extensions depend on the Databricks Git export format. Job YAML export and final Git publication are pending at the time of writing.

## 9. Actual execution results — Day 1 (13 December 2026)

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
4. Recreate the three jobs using their configuration files once exported. Remap workspace notebook paths and nested Run Job IDs to the target workspace.
5. Configure the scheduled and file-arrival triggers, job parameters, task dependencies and local notification recipients. Initially keep triggers paused while verifying configuration.
6. Release the full-load CSV and incremental files in order. Run extraction and verify the orchestration and control state before enabling unattended operation.
7. Use `validations/final_validation` and the notebook checks to verify the data and processing outcome.

A compatible Databricks environment with Unity Catalog, Serverless compute, external GitHub access and the necessary permissions is required. Job YAMLs may require workspace-specific adjustments; they are not assumed to be directly portable.

## 12. Current scope and next steps

The implemented pipeline is batch-only. Historical as-of Fact key lookup, reconstruction of every within-batch SCD2 change, automated FAILED control-row logging, atomic source publishing and fully automated rejection reconciliation are outside the current implementation. Invalid payment dates converted by `try_cast` become NULL in Bronze; the original CSV remains available. Watermark and SUCCESS updates are separate operations, not a single cross-table transaction.

| Planned execution | Status |
| --- | --- |
| December 13: full load and batches 01–04 | Succeeded |
| December 14: batches 05–06 | Pending |
| December 15: batches 07–08 | Pending |
| December 16: batches 09–10 | Pending |
| Job YAML export and SQL query publication | Pending |
| Feature-branch push, peer review and merge into main | Pending |

The complete eleven-file acceptance test has not yet finished. Update this README with the remaining verified results as they become available.

---

**Author:** Manikanta Mounesh Teja  
**Project type:** Independent data engineering portfolio | Synthetic dataset | Batch processing
