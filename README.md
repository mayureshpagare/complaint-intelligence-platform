# Complaint Intelligence Platform — Data Engineering + Data Science on CFPB Complaints

An end-to-end Data Engineering and Data Science project on the public **CFPB Consumer Complaint Database**. Raw complaints are stored in a highly available **MongoDB** replica set, processed with **Apache Spark** into a Parquet lake, and modeled with **dbt** into a **star-schema warehouse**. They are explored and tested statistically, classified with **SparkML** and **PyTorch**, scored for likely **monetary relief**, made searchable with **BM25 + vector hybrid retrieval**, mined for themes and anomalies, and reported in **Apache Superset**. Everything runs locally at ₹0, and every component maps to a GCP service.

> **Status:** 🚧 In progress — see [Progress](#progress)

---

## Two halves, one platform

| | Data Engineering | Data Science |
|---|---|---|
| **Question** | Can the data be trusted, replayed and served? | What do the complaints tell us, and what can we predict? |
| **Work** | HA MongoDB, Spark lake, dbt star schema with SCD2, data-quality gates, Airflow | EDA, hypothesis tests, two prediction problems, search evaluation, clustering, anomalies |
| **Roadmap** | Stages 1, 2 and 5 | Stages 3, 4 and 5 |
| **Write-up** | `docs/data_engineering.md` (task 5.5) | `docs/data_science.md` (task 5.5) |

The halves depend on each other: the models train on the pipeline's tested Silver data, and their predictions go back into the warehouse.

---

## Why this project

- **Real-world data:** 2.4 million real consumer complaints, about 675,000 of them with free-text narratives, and real quality problems (missing narratives, `XXXX` PII masking, heavy class imbalance, product categories renamed over the years).
- **Engineering + science together:** the same data powers a warehouse, statistical analysis, two prediction problems, a search engine and dashboards.
- **Production habits:** idempotent pipelines, data-quality gates, HA database, CI, honest held-out metrics.
- **GCP-ready design:** every local tool is chosen to mirror a GCP service (table below).

---

## Architecture

```mermaid
flowchart LR
    A[CFPB narratives archive<br/>zipped CSV] --> B[Ingestion<br/>Python]
    B --> C[(MongoDB<br/>3-node replica set<br/>raw documents)]
    C --> D[Spark<br/>Bronze → Silver<br/>Parquet lake]
    D --> E[dbt<br/>PostgreSQL warehouse<br/>star schema + SCD2]
    D --> N[EDA + hypothesis tests]
    D --> F[SparkML<br/>TF-IDF + LogReg]
    D --> G[PyTorch<br/>embeddings + classifier]
    D --> O[Relief model<br/>structured features]
    D --> H[Retrieval<br/>BM25 + pgvector]
    D --> M[Data mining<br/>k-means + anomalies]
    F --> E
    G --> E
    O --> E
    M --> E
    G --> I[FastAPI<br/>classify + search]
    H --> I
    E --> J[Superset dashboards]
    K[Airflow] -.orchestrates.-> B & D & E & F
    L[Apache Beam<br/>simulated stream, optional] -.-> E
```

| Layer | Purpose | Key rules |
|---|---|---|
| **Landing** | Raw files exactly as downloaded | SHA-256 manifest per file; folder dated by CFPB's publish date |
| **MongoDB (raw)** | Operational document store, HA | Upsert on `complaint_id`; adds `_ingested_at`, `_source_file`; no business logic |
| **Bronze** | Replayable raw copy in the lake | Parquet, partitioned by `year/month`, overwrite per partition |
| **Silver** | Clean, typed, deduped complaints | Logged cleaning rules, PII-mask handling, `days_to_company` (received → sent to company), `has_monetary_relief` |
| **Warehouse** | Analytics-ready star schema | `fct_complaints` (one row per complaint), SCD2 `dim_company`, dbt tests |
| **Analysis / ML / Retrieval** | Findings, predictions, search, themes | Fixed splits and seeds; metrics saved as JSON; results written back to the warehouse |
| **Serving** | API + dashboards | Stateless API behind a load balancer; Superset reads the warehouse only |

---

## Tech stack and GCP mapping

| Concern | Local (₹0) | GCP equivalent |
|---|---|---|
| Document store | MongoDB 7 Community (replica set) | Firestore / MongoDB Atlas on GCP |
| Batch processing | Apache Spark 3.5 (PySpark) | Dataproc / Dataproc Serverless |
| Stream processing (optional) | Apache Beam (DirectRunner) | Dataflow |
| Lake | Local Parquet folders | Cloud Storage |
| Warehouse | PostgreSQL 16 + dbt-core | BigQuery + dbt |
| Vector search | pgvector (HNSW) | AlloyDB AI / Vertex AI Vector Search |
| Analysis + statistics | Jupyter, pandas, SciPy | Vertex AI Workbench / BigQuery |
| ML training | SparkML, PyTorch (CPU / free Colab) | Vertex AI Training |
| Experiment tracking | MLflow (local) | Vertex AI Experiments |
| API | FastAPI + nginx (2 replicas) | Cloud Run |
| BI | Apache Superset | Looker / Looker Studio |
| Orchestration | Apache Airflow (Docker) | Cloud Composer |
| CI | GitHub Actions | Cloud Build |

---

## Roadmap

Each stage ends with a working demo. The "done when" checks are the minimum bar.

The work is split evenly: 13 Data Engineering tasks (**DE**), 13 Data Science tasks (**DS**), 4 shared tasks (**Both**) and 1 optional task.

### Stage 1 — Foundations: NoSQL + high availability
| # | Track | Task | Done when |
|---|---|---|---|
| 1.1 | DE | Repo skeleton, `config/platform.yaml`, `.env.example`, venv, pinned `requirements.txt` | `python -c "import pyspark, pymongo"` works; config loads in one helper function |
| 1.2 | DE | Docker Compose: 3-node MongoDB replica set | `rs.status()` shows 1 PRIMARY + 2 SECONDARY |
| 1.3 | DE | Download script for the CFPB archive files (resumable, checksummed) | Re-running skips the download if the checksum matches |
| 1.4 | DE | Ingest into MongoDB with a deliberate document model and upserts | Running ingest twice leaves the document count unchanged |
| 1.5 | DE | Indexes + 3 aggregation pipelines (monthly volume by product, monetary relief rate by company, median days to reach the company by state) | `explain()` shows `IXSCAN`, not `COLLSCAN`, for the indexed query |
| 1.6 | DE | Failover demo: continuous writes, kill the primary, measure the election | Log shows a new primary and zero lost acknowledged writes (`w: "majority"`) |

### Stage 2 — Lake + warehouse: Spark, dbt, complex SQL
| # | Track | Task | Done when |
|---|---|---|---|
| 2.1 | DE | Spark job: MongoDB → Bronze Parquet (Mongo Spark Connector) | Bronze row count = Mongo document count |
| 2.2 | DE | Silver cleaning with logged rules | Rule → rows-dropped table printed and saved; reconciliation passes |
| 2.3 | DE | Spark tuning experiments (partitions, broadcast join, caching, AQE) | `docs/spark_tuning.md` has before/after timings you measured |
| 2.4 | DE | Load Silver into Postgres staging | Staging row count = Silver row count |
| 2.5 | DE | dbt star schema: `dim_company` (SCD2 snapshot), `dim_product`, `dim_date`, `dim_geography`, `fct_complaints`, two marts | `dbt build` passes all tests, including one custom test |
| 2.6 | DE | 8 complex SQL queries (window functions, CTEs, `ROLLUP`, gaps-and-islands, percentiles) | Each query has a comment naming the business question and runs in under ~5 s on the sample |

### Stage 3 — Data science: analysis, statistics, SparkML + PyTorch
| # | Track | Task | Done when |
|---|---|---|---|
| 3.1 | DS | EDA notebook on Silver: volumes, missingness, class balance, narrative length, relief rates | `docs/eda.md` has 5 findings, each with a chart and a "so what" |
| 3.2 | DS | 2–3 hypothesis tests (for example, does the relief rate differ by submission channel?) | Effect sizes and confidence intervals reported, not only p-values |
| 3.3 | DS | ML basics + problem framing: predict `product` from the narrative; baseline (majority class) | Baseline macro F1 recorded in `metrics/baseline.json` |
| 3.4 | DS | Fixed stratified train/val/test split saved to disk, plus a later-period test set (March 2026) | Same split reloads identically; class proportions match; the later period overlaps no training dates |
| 3.5 | DS | SparkML pipeline: tokenize → stop words → TF-IDF → LogisticRegression, plus one comparison model, tuned with `CrossValidator` | Best params, test macro F1 and confusion matrix saved; beats the baseline; validation vs test gap explained |
| 3.6 | DS | PyTorch classifier (your own `Dataset`, `DataLoader`, training loop, early stopping, class weights) on sentence embeddings | Loss curves saved; test metrics in `metrics/pytorch.json`; runs tracked in MLflow |
| 3.7 | DS | Comparison write-up + error analysis (including the later-period test set) + predictions written to the warehouse | `docs/ml_comparison.md` table filled from the JSON files; `fct_predictions` exists |
| 3.8 | DS | Monetary relief model on structured features known when the complaint arrives | `metrics/relief.json` has PR-AUC vs baseline and a calibration score; chosen threshold and top features explained in `docs/relief_model.md` |

### Stage 4 — Retrieval + data mining
| # | Track | Task | Done when |
|---|---|---|---|
| 4.1 | DS | BM25 retriever over narratives | Top-10 results for a test query look relevant |
| 4.2 | DS | Embeddings into pgvector with an HNSW index | Vector query returns in under ~100 ms on the sample |
| 4.3 | DS | Hybrid ranking with Reciprocal Rank Fusion | Hybrid results available through one function with a `mode` argument |
| 4.4 | DS | Labeled query set (~30 queries) + evaluation (Recall@10, MRR, nDCG@10) | Results table for BM25 vs vector vs hybrid in `docs/retrieval.md` |
| 4.5 | DS | k-means themes (silhouette for k) + volume anomaly detection | Clusters labeled with top terms; anomalies table in the warehouse |

### Stage 5 — Serving, orchestration, reporting
| # | Track | Task | Done when |
|---|---|---|---|
| 5.1 | Both | FastAPI: `/classify`, `/search`, `/health`, with 2 replicas behind nginx | Stopping one API container doesn't break requests |
| 5.2 | Both | Superset: Complaint Trends + Model & Themes dashboards | Dashboards exported as JSON into `superset/` |
| 5.3 | DE | Airflow DAG with a data-quality gate | A forced bad-data run fails at the gate, not downstream |
| 5.4 | Both | GitHub Actions: ruff, mypy, pytest, `dbt build` on sample data | CI is green on a pull request |
| 5.5 | Both | Write-up: README results, screenshots, `docs/data_engineering.md`, `docs/data_science.md` | Every number traces to a metrics file or log |
| 5.6 | Optional (DE) | *Optional:* Apache Beam simulated stream with fixed windows | Windowed counts per product land in Postgres |

---

## Repository structure

```
.
├── README.md
├── requirements.txt
├── docker-compose.yml
├── .env.example
├── config/
│   └── platform.yaml             # Paths, sample size, connection names, model settings
├── src/
│   ├── common/                   # Config loader, logging, Spark/Mongo session helpers
│   ├── ingest/                   # Download + load into MongoDB
│   ├── bronze/
│   ├── silver/
│   ├── load/                     # Silver → Postgres staging
│   ├── quality/                  # Reconciliation + assertions
│   ├── analysis/                 # Reusable EDA + statistics helpers
│   ├── ml/
│   │   ├── sparkml/
│   │   ├── pytorch/
│   │   └── relief/               # Monetary relief model
│   ├── retrieval/                # BM25, vectors, hybrid, evaluation
│   ├── mining/                   # Clustering, anomalies
│   └── api/                      # FastAPI app
├── notebooks/                    # EDA and hypothesis tests
├── beam/                         # Streaming pipeline (optional)
├── dbt/                          # dbt project: staging, dims, facts, marts, snapshots, tests
├── sql/analysis/                 # Hand-written complex SQL
├── orchestration/airflow/dags/
├── superset/                     # Exported dashboards
├── infra/                        # nginx config, failover demo, Mongo init scripts
├── metrics/                      # Saved model + retrieval metrics (JSON)
├── tests/
├── docs/
│   ├── data_engineering.md       # Entry page: the platform
│   ├── data_science.md           # Entry page: the analysis and models
│   ├── high_availability.md
│   ├── spark_tuning.md
│   ├── data_model.md
│   ├── eda.md
│   ├── ml_comparison.md
│   ├── relief_model.md
│   ├── retrieval.md
│   └── screenshots/
└── data/                         # Git-ignored: landing/, bronze/, silver/, models/
```

---

## Getting started

### Prerequisites

- Python 3.11 or 3.12
- Java (required by Spark — check the version your Spark release supports)
- Docker Desktop (WSL 2 backend on Windows)
- ~20 GB free disk space for the full dataset (much less with the default sample)

### Setup

```powershell
git clone <this-repo>
cd <this-repo>
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env
```

> Spark, the MongoDB Spark Connector and Java versions must be compatible — check the connector's compatibility table before pinning. Install the **CPU** build of PyTorch unless you're training on Colab.

---

## Data quality

Silver cleaning rules and how many rows each removed (filled in after running):

| Rule | Rows dropped | % of sample |
|---|---|---|
| Missing narrative (ML/search subset only) | _TBD_ | _TBD_ |
| Duplicate `complaint_id` | _TBD_ | _TBD_ |
| Invalid or future `date_received` | _TBD_ | _TBD_ |
| Unmappable legacy product names | _TBD_ | _TBD_ |

Each run also reconciles row counts Mongo → Bronze → Silver → warehouse and fails if assertions break.

---

## Results

### Product classification (test set)
| Model | Macro F1 | Weighted F1 | Train time | Inference latency |
|---|---|---|---|---|
| Majority-class baseline | _TBD_ | _TBD_ | — | — |
| SparkML TF-IDF + LogReg | _TBD_ | _TBD_ | _TBD_ | _TBD_ |
| PyTorch embeddings + MLP | _TBD_ | _TBD_ | _TBD_ | _TBD_ |

### Monetary relief prediction (test set)
| Model | PR-AUC | Brier score | Chosen threshold |
|---|---|---|---|
| Base-rate baseline | _TBD_ | _TBD_ | — |
| Relief model | _TBD_ | _TBD_ | _TBD_ |

### Retrieval (~30 labeled queries)
| Method | Recall@10 | MRR | nDCG@10 |
|---|---|---|---|
| BM25 | _TBD_ | _TBD_ | _TBD_ |
| Vector | _TBD_ | _TBD_ | _TBD_ |
| Hybrid (RRF) | _TBD_ | _TBD_ | _TBD_ |

### High availability
| Metric | Value |
|---|---|
| Failover election time | _TBD_ |
| Acknowledged writes lost | _TBD_ |

---

## Progress

- [ ] **Stage 1 — Foundations:** MongoDB replica set, ingestion, indexes, aggregations, failover demo
- [ ] **Stage 2 — Lake + warehouse:** Bronze/Silver in Spark, dbt star schema with SCD2, complex SQL
- [ ] **Stage 3 — Data science:** EDA, hypothesis tests, baseline, SparkML, PyTorch, comparison, relief model
- [ ] **Stage 4 — Retrieval + data mining:** BM25, vectors, hybrid, evaluation, clusters, anomalies
- [ ] **Stage 5 — Serving + orchestration:** API, Superset, Airflow, CI, write-up (Beam optional)

---

## Data source

CFPB's official [Consumer Complaint Database Narratives Archive](https://www.consumerfinance.gov/foia-requests/foia-electronic-reading-room/cfpb-consumer-complaint-database-narratives-archive/). It is public and free, and covers complaints received from December 2011 to August 2026 in 21 zipped CSV files.

**Why the archive and not the live database:** CFPB [removed complaint narratives](https://cfpb.github.io/api/ccdb/release-notes.html) from the live database in 2026, and the text models and search need them.

This project uses three of the files, listed in `config/platform.yaml`:

| Period | Zip size | Complaints | With narrative | Used for |
|---|---|---|---|---|
| Nov 2022 – Aug 2023 | 116 MB | 987,495 | 388,495 | Main data |
| Jan – Feb 2025 | 75 MB | 811,019 | 265,405 | Main data |
| Mar 2026 | 22 MB | 614,945 | 21,640 | Later-period test set |

**Known limits**
- Narratives appear only where the consumer agreed to publish them, so they don't represent all complaints.
- The share with a narrative falls from 39% in the first file to 4% in March 2026, and the product mix changes too. Results on the later period need to be read with that in mind.
- Complaint counts are not adjusted for company size, so they can't rank companies by themselves.

## Author

Mayuresh Pagare — [LinkedIn](https://linkedin.com/in/mayuresh-pagare) · [GitHub](https://github.com/mayureshpagare)
