# Complaint Intelligence Platform — Data + AI on CFPB Complaints

An end-to-end Data and AI engineering project on the public **CFPB Consumer Complaint Database**. Raw complaints are stored in a highly available **MongoDB** replica set, processed with **Apache Spark** into a Parquet lake, and modeled with **dbt** into a **star-schema warehouse**. They are classified with **SparkML** and **PyTorch**, made searchable with **BM25 + vector hybrid retrieval**, mined for themes and anomalies, and reported in **Apache Superset**. Everything runs locally at ₹0, and every component maps to a GCP service.

> **Status:** 🚧 In progress — see [Progress](#progress)

---

## Why this project

- **Real-world data:** millions of real consumer complaints with free-text narratives and real quality problems (missing narratives, `XXXX` PII masking, heavy class imbalance, product categories renamed over the years).
- **Data + AI together:** the same data powers a warehouse, two ML models, a search engine and dashboards.
- **Production habits:** idempotent pipelines, data-quality gates, HA database, CI, honest held-out metrics.
- **GCP-ready design:** every local tool is chosen to mirror a GCP service (table below).

---

## Architecture

```mermaid
flowchart LR
    A[CFPB complaints<br/>CSV / JSON] --> B[Ingestion<br/>Python]
    B --> C[(MongoDB<br/>3-node replica set<br/>raw documents)]
    C --> D[Spark<br/>Bronze → Silver<br/>Parquet lake]
    D --> E[dbt<br/>PostgreSQL warehouse<br/>star schema + SCD2]
    D --> F[SparkML<br/>TF-IDF + LogReg]
    D --> G[PyTorch<br/>embeddings + classifier]
    D --> H[Retrieval<br/>BM25 + pgvector]
    D --> M[Data mining<br/>k-means + anomalies]
    F --> E
    G --> E
    M --> E
    G --> I[FastAPI<br/>classify + search]
    H --> I
    E --> J[Superset dashboards]
    K[Airflow] -.orchestrates.-> B & D & E & F
    L[Apache Beam<br/>simulated stream] --> E
```

| Layer | Purpose | Key rules |
|---|---|---|
| **Landing** | Raw file exactly as downloaded | Checksummed, dated folder |
| **MongoDB (raw)** | Operational document store, HA | Upsert on `complaint_id`; adds `_ingested_at`, `_source_file`; no business logic |
| **Bronze** | Replayable raw copy in the lake | Parquet, partitioned by `year/month`, overwrite per partition |
| **Silver** | Clean, typed, deduped complaints | Logged cleaning rules, PII-mask handling, `days_to_response`, `is_disputed` |
| **Warehouse** | Analytics-ready star schema | `fct_complaints` (one row per complaint), SCD2 `dim_company`, dbt tests |
| **ML / Retrieval** | Predictions, search, themes | Fixed splits and seeds; metrics saved as JSON; results written back to the warehouse |
| **Serving** | API + dashboards | Stateless API behind a load balancer; Superset reads the warehouse only |

---

## Tech stack and GCP mapping

| Concern | Local (₹0) | GCP equivalent |
|---|---|---|
| Document store | MongoDB 7 Community (replica set) | Firestore / MongoDB Atlas on GCP |
| Batch processing | Apache Spark 3.5 (PySpark) | Dataproc / Dataproc Serverless |
| Stream processing | Apache Beam (DirectRunner) | Dataflow |
| Lake | Local Parquet folders | Cloud Storage |
| Warehouse | PostgreSQL 16 + dbt-core | BigQuery + dbt |
| Vector search | pgvector (HNSW) | AlloyDB AI / Vertex AI Vector Search |
| ML training | SparkML, PyTorch (CPU / free Colab) | Vertex AI Training |
| Experiment tracking | MLflow (local) | Vertex AI Experiments |
| API | FastAPI + nginx (2 replicas) | Cloud Run |
| BI | Apache Superset | Looker / Looker Studio |
| Orchestration | Apache Airflow (Docker) | Cloud Composer |
| CI | GitHub Actions | Cloud Build |

---

## Roadmap

Each stage ends with a working demo and a set of interview questions. The "done when" checks are the minimum bar.

### Stage 1 — Foundations: NoSQL + high availability
| # | Task | Done when |
|---|---|---|
| 1.1 | Repo skeleton, `config/platform.yaml`, `.env.example`, venv, pinned `requirements.txt` | `python -c "import pyspark, pymongo"` works; config loads in one helper function |
| 1.2 | Docker Compose: 3-node MongoDB replica set | `rs.status()` shows 1 PRIMARY + 2 SECONDARY |
| 1.3 | Download script for the CFPB file (resumable, checksummed) | Re-running skips the download if the checksum matches |
| 1.4 | Ingest into MongoDB with a deliberate document model and upserts | Running ingest twice leaves the document count unchanged |
| 1.5 | Indexes + 3 aggregation pipelines (monthly volume by product, dispute rate by company, median response days by state) | `explain()` shows `IXSCAN`, not `COLLSCAN`, for the indexed query |
| 1.6 | Failover demo: continuous writes, kill the primary, measure the election | Log shows a new primary and zero lost acknowledged writes (`w: "majority"`) |

### Stage 2 — Lake + warehouse: Spark, dbt, complex SQL
| # | Task | Done when |
|---|---|---|
| 2.1 | Spark job: MongoDB → Bronze Parquet (Mongo Spark Connector) | Bronze row count = Mongo document count |
| 2.2 | Silver cleaning with logged rules | Rule → rows-dropped table printed and saved; reconciliation passes |
| 2.3 | Spark tuning experiments (partitions, broadcast join, caching, AQE) | `docs/spark_tuning.md` has before/after timings you measured |
| 2.4 | Load Silver into Postgres staging | Staging row count = Silver row count |
| 2.5 | dbt star schema: `dim_company` (SCD2 snapshot), `dim_product`, `dim_date`, `dim_geography`, `fct_complaints`, two marts | `dbt build` passes all tests, including one custom test |
| 2.6 | 8 complex SQL queries (window functions, CTEs, `ROLLUP`, gaps-and-islands, percentiles) | Each query has a comment naming the business question and runs in under ~5 s on the sample |

### Stage 3 — Machine learning: SparkML + PyTorch
| # | Task | Done when |
|---|---|---|
| 3.1 | ML basics + problem framing: predict `product` from the narrative; baseline (majority class) | Baseline macro F1 recorded in `metrics/baseline.json` |
| 3.2 | Fixed stratified train/val/test split saved to disk | Same split reloads identically; class proportions match across splits |
| 3.3 | SparkML pipeline: tokenize → stop words → TF-IDF → LogisticRegression, plus one comparison model | Test macro F1 + confusion matrix saved; beats the baseline |
| 3.4 | Tuning with `CrossValidator` | Best params saved; validation vs test gap explained in your own words |
| 3.5 | PyTorch classifier (your own `Dataset`, `DataLoader`, training loop, early stopping, class weights) on sentence embeddings | Loss curves saved; test metrics in `metrics/pytorch.json`; runs tracked in MLflow |
| 3.6 | Comparison write-up + error analysis + predictions written to the warehouse | `docs/ml_comparison.md` table filled from the JSON files; `fct_predictions` exists |

### Stage 4 — Retrieval + data mining
| # | Task | Done when |
|---|---|---|
| 4.1 | BM25 retriever over narratives | Top-10 results for a test query look relevant |
| 4.2 | Embeddings into pgvector with an HNSW index | Vector query returns in under ~100 ms on the sample |
| 4.3 | Hybrid ranking with Reciprocal Rank Fusion | Hybrid results available through one function with a `mode` argument |
| 4.4 | Labeled query set (~30 queries) + evaluation (Recall@10, MRR, nDCG@10) | Results table for BM25 vs vector vs hybrid in `docs/retrieval.md` |
| 4.5 | k-means themes (silhouette for k) + volume anomaly detection | Clusters labeled with top terms; anomalies table in the warehouse |

### Stage 5 — Serving, orchestration, reporting
| # | Task | Done when |
|---|---|---|
| 5.1 | FastAPI: `/classify`, `/search`, `/health`, with 2 replicas behind nginx | Stopping one API container doesn't break requests |
| 5.2 | Superset: Complaint Trends + Model & Themes dashboards | Dashboards exported as JSON into `superset/` |
| 5.3 | Airflow DAG with a data-quality gate | A forced bad-data run fails at the gate, not downstream |
| 5.4 | Apache Beam simulated stream with fixed windows | Windowed counts per product land in Postgres |
| 5.5 | GitHub Actions: ruff, mypy, pytest, `dbt build` on sample data | CI is green on a pull request |
| 5.6 | README results, screenshots, interview notes, resume bullets from measured numbers | Every number in the resume bullets traces to a metrics file or log |

---

## Repository structure

```
.
├── README.md
├── PROMPT.md                     # Mentor instructions for an AI pair-programmer
├── CLAUDE.md                     # Reply format rules for Claude Code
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
│   ├── ml/
│   │   ├── sparkml/
│   │   └── pytorch/
│   ├── retrieval/                # BM25, vectors, hybrid, evaluation
│   ├── mining/                   # Clustering, anomalies
│   └── api/                      # FastAPI app
├── beam/                         # Streaming pipeline
├── dbt/                          # dbt project: staging, dims, facts, marts, snapshots, tests
├── sql/analysis/                 # Hand-written complex SQL
├── orchestration/airflow/dags/
├── superset/                     # Exported dashboards
├── infra/                        # nginx config, failover demo, Mongo init scripts
├── metrics/                      # Saved model + retrieval metrics (JSON)
├── tests/
├── docs/
│   ├── high_availability.md
│   ├── spark_tuning.md
│   ├── data_model.md
│   ├── ml_comparison.md
│   ├── retrieval.md
│   ├── interview_notes.md
│   └── screenshots/
└── data/                         # Git-ignored: landing/, bronze/, silver/, models/
```

---

## Getting started

### Prerequisites

- Python 3.10+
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

### Classification (test set)
| Model | Macro F1 | Weighted F1 | Train time | Inference latency |
|---|---|---|---|---|
| Majority-class baseline | _TBD_ | _TBD_ | — | — |
| SparkML TF-IDF + LogReg | _TBD_ | _TBD_ | _TBD_ | _TBD_ |
| PyTorch embeddings + MLP | _TBD_ | _TBD_ | _TBD_ | _TBD_ |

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
- [ ] **Stage 3 — Machine learning:** baseline, SparkML, PyTorch, comparison
- [ ] **Stage 4 — Retrieval + data mining:** BM25, vectors, hybrid, evaluation, clusters, anomalies
- [ ] **Stage 5 — Serving + orchestration:** API, Superset, Airflow, Beam, CI, write-up

---

## Data source

[CFPB Consumer Complaint Database](https://www.consumerfinance.gov/data-research/consumer-complaints/). Public, free, updated daily. Check the download page for the current file format and size before writing the download script.

## Author

Mayuresh Pagare — [LinkedIn](https://linkedin.com/in/mayuresh-pagare) · [GitHub](https://github.com/mayureshpagare)
