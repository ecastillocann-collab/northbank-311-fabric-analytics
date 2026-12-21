# Northbank 311: Microsoft Fabric Lakehouse Analytics

**Author:** Erick Castillo-Canas · **Stack:** Microsoft Fabric (OneLake Lakehouse, PySpark, Delta Lake, Data Factory), T-SQL, Power BI (PBIP), DAX, Python

Would 4,000 late-reported closure records change which team should get an extra service crew? After the correction, **Eastbank Roads was still first**. It held 1,239 requests open for 30 days or more, 39.7% of the city's aged backlog.

Northbank 311 is an end-to-end Microsoft Fabric analytics project built on **1,000,000 synthetic service requests** from a fictional city, covering **April 2024 to March 2026**. It runs from cloud provisioning through ingestion, data-quality gates, idempotent Delta Lake merges, reconciliation, pipeline verification, SQL review and a two-page Power BI report, and ends in a written staffing recommendation.

## Power BI report preview

### Service operations
![Northbank 311 Service operations dashboard](docs/images/01-service-operations.png)

### Closure corrections
![Northbank 311 Closure corrections dashboard](docs/images/02-closure-corrections.png)

### Team performance
![Northbank 311 Team performance dashboard](docs/images/03-team-performance.png)

## Environment

| Layer | Setup |
|---|---|
| Identity and access | Microsoft Entra ID directory; access assigned through Azure resource group RBAC |
| Capacity | Fabric **F2** capacity deployed in **Canada East**, attached to the Fabric workspace |
| Storage | OneLake **Lakehouse** (bronze files plus Delta tables) |
| Processing | PySpark notebook with Delta Lake `MERGE` |
| Orchestration | Fabric Data Factory pipeline running the notebook in verification mode |
| Reporting | Lakehouse SQL analytics endpoint (T-SQL) and a 2-page Power BI project (PBIP) |

## Architecture

```mermaid
flowchart LR
    subgraph GEN["Generation (seeded, NumPy)"]
        A["Extract A<br/>first 12 months<br/>450,000 requests"]
        B["Extract B<br/>24 months<br/>1,000,000 requests"]
        C["Extract C<br/>4,000 late March closures"]
    end
    subgraph LH["OneLake Lakehouse"]
        BR["Bronze<br/>raw copies + SHA-256 hash check"]
        DQ{"Data-quality gate<br/>keys, dates, priorities"}
        RJ["nb311_rejects<br/>36 invalid records isolated"]
        SV["nb311_silver<br/>current revision per request<br/>Delta MERGE if newer"]
        GD["nb311_gold<br/>4,800 aggregate rows<br/>releases A, B, C"]
        CK["nb311_checks<br/>batch controls"]
    end
    subgraph VER["Verification"]
        DF["Data Factory pipeline<br/>notebook mode = VERIFY"]
        SQL["T-SQL review queries"]
        PY["tests/verify.py<br/>local, standard library"]
    end
    subgraph OUT["Reporting"]
        PBI["Power BI, 2 pages<br/>Operations · Corrections"]
        DEC["Decision note<br/>90-day Eastbank Roads pilot"]
    end
    A --> BR
    B --> BR
    C --> BR
    BR --> DQ
    DQ -- invalid --> RJ
    DQ -- valid --> SV
    SV --> GD
    SV --> CK
    GD --> DF
    GD --> SQL
    GD --> PY
    GD --> PBI
    SQL --> DEC
    PBI --> DEC
```

## Results

### Late closures restated at March 31, 2026

| Citywide measure | Initial release B | Revised release C | Change |
|---|---:|---:|---:|
| March intake | 46,630 | 46,630 | 0 |
| March closures | 46,535 | 50,535 | +4,000 |
| Open at month end | 19,250 | 15,250 | −4,000 |
| Open for 30+ days | 4,029 | 3,119 | −910 |
| Urgent and open for 30+ days | 175 | 145 | −30 |

The 4,000 closures happened in March but were reported later. They are counted in the month they took effect, not the month they arrived. The revised balance reconciles: 19,155 open at the end of February + 46,630 March intake − 50,535 March closures = 15,250.

### Staffing recommendation

| Team | Initial aged | Revised aged | Urgent aged | All open | Aged share of open |
|---|---:|---:|---:|---:|---:|
| Eastbank Roads | 1,621 | 1,239 | 83 | 1,951 | 63.5% |
| Brookside Lighting | 556 | 426 | 20 | 1,010 | 42.2% |

**Recommendation: assign one additional crew to Eastbank Roads for a 90-day pilot.** It leads before and after the correction, has 813 more aged requests than the runner-up, leads on aged share among teams with at least 100 open requests, and carries the most urgent aged work. The full note, including the pilot evaluation plan, is in [docs/decision.md](docs/decision.md).

## Engineering and verification highlights

- **End-to-end run in 83 seconds.** The Fabric FULL run processed all 1,000,000 requests through ingestion, validation, merges, monthly aggregation and checks in 83 seconds.
- **Idempotent Delta Lake MERGE.** Incoming rows update an existing request only when the revision number is newer (`whenMatchedUpdateAll(condition="s.revision>t.revision")`). Replaying the correction batch left the record count, revision sum, closure count and row checksum unchanged.
- **Data-quality gate with quarantine.** 36 invalid records (impossible dates, reversed dates, invalid priorities) were isolated in `nb311_rejects` rather than dropped silently. A configurable rejection threshold stops publication, and the `FAIL_C` mode drills a real pipeline failure.
- **Source integrity.** Each generated extract is checked against an expected SHA-256 hash before parsing, and raw copies are kept in bronze.
- **Monthly backlog balance verification.** Every month in every release must satisfy opening backlog + intake − closures = closing backlog. Boundary rules are tested explicitly: a request open exactly 30 days counts as aged, and a request closed on month end is not open.
- **Release versioning.** Releases A, B and C sit side by side in `nb311_gold` (4,800 rows). One release is selected before any total is calculated, so corrections never overwrite the earlier view.
- **Pipeline verification.** A Data Factory notebook activity reruns the notebook in `VERIFY` mode against the published tables. [tests/verify.py](tests/verify.py) reruns the review SQL locally in SQLite and checks 4,800 rows, 24 monthly control totals, district balances, duplicate keys, boundary cases and the 40-team ranking.
- **Power BI report.** The PBIP project pairs a semantic model, with the synthetic aggregate data embedded in import mode, and 13 DAX measures across two report pages. **Operations** compares demand, closures and the age of outstanding work. **Corrections** compares the initial and revised releases. The measures add intake and closures over the selected period and take the final month's balance for outstanding work.

## Repository map

```
northbank-311-fabric-analytics/
├── README.md
├── fabric/
│   ├── Northbank311_Run.ipynb   PySpark notebook: generate, validate, merge, aggregate, verify (modes FULL / VERIFY / FAIL_C)
│   └── pipeline.md             Fabric setup and Data Factory verification pipeline steps
├── sql/
│   └── Review.sql              T-SQL review queries for the Lakehouse SQL analytics endpoint
├── powerbi/
│   ├── Northbank.pbip          Power BI project entry point
│   ├── Northbank.Report/       Report definition, pages Operations and Corrections
│   ├── Northbank.SemanticModel/ Import semantic model with embedded synthetic aggregates and DAX measures
│   └── Measures.dax            DAX measures, listed for reading
├── data/
│   ├── nb311_gold.csv          Published aggregates, 4,800 rows across releases A, B and C
│   ├── monthly.csv             Independent monthly control totals, 24 months
│   └── Ranking.csv             All 40 teams ranked by aged backlog
├── docs/
│   ├── decision.md             Staffing decision note
│   └── images/                 Power BI report screenshots (Operations, Corrections, Teams)
├── tests/
│   └── verify.py               Local verification (Python 3.11+, standard library only)
└── tools/
    └── generate.py             Optional: regenerate extracts A, B and C (NumPy 2.x)
```

The raw extracts A, B and C are large generated files and are not stored in the repository. The notebook generates them on the driver, and [tools/generate.py](tools/generate.py) recreates them locally.

## Quick local verification

From the repository root, with Python 3.11 or later and no cloud account:

```sh
python tests/verify.py
```

Expected output:

```
PASS | 24 months | 40 teams | 1,000,000 requests | 15,250 open | 3,119 aged
```

To review the rest, read the [decision note](docs/decision.md) and the [notebook](fabric/Northbank311_Run.ipynb), then open [powerbi/Northbank.pbip](powerbi/Northbank.pbip) in Power BI Desktop and select Refresh.

## Reproduce in Microsoft Fabric

Follow [fabric/pipeline.md](fabric/pipeline.md). Use a dedicated workspace on active Fabric capacity, create a fresh Lakehouse, import the notebook, attach the Lakehouse as default, and run all cells with `mode = "FULL"`. Then create a Data Factory pipeline with a Notebook activity, set the `mode` parameter to `VERIFY`, and run it once.

## Data note

All records are synthetic and generated for a fictional city. The generator deliberately gives selected teams longer waits so the ranking has a clear signal. The project demonstrates reconciliation of late corrections and a tested staffing recommendation on request counts.
