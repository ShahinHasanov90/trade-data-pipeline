# ETL Pipeline Framework

[![Python 3.9+](https://img.shields.io/badge/python-3.9+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![CI](https://img.shields.io/badge/CI-passing-brightgreen.svg)]()
[![Code style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)

A modular ETL framework for processing customs and trade data. Supports parallel ingestion, configurable validation rules, and pluggable transformations. Built for high-volume trade compliance workflows where data quality and auditability are non-negotiable.

## Architecture

```
                          pipeline_config.yaml
                                  |
                                  v
  +-----------+    +-----------------------------+    +-----------+
  |           |    |         Pipeline            |    |           |
  |  Sources  |--->|  Extract -> Transform ->    |--->|  Targets  |
  |           |    |            Load             |    |           |
  +-----------+    +-----------------------------+    +-----------+
       |                  |            |                    |
       v                  v            v                    v
  +----------+    +------------+  +-----------+    +------------+
  | CSV      |    | Validation |  | Enrichment|    | PostgreSQL |
  | Database |    | Rules      |  | HS Codes  |    | (Upsert)   |
  | API      |    | Schemas    |  | Countries |    |            |
  +----------+    +------------+  +-----------+    +------------+
                          |
                          v
                  +----------------+
                  |   Monitoring   |
                  |  (structlog)   |
                  |  Timing, Counts|
                  |  Error Rates   |
                  +----------------+
```

## Features

- **Pluggable extractors** -- CSV files, SQL databases, with a clean abstract interface for custom sources
- **Configurable validation** -- Define rules in YAML: required fields, type checks, range constraints, regex patterns, and custom validators
- **Trade data enrichment** -- Built-in HS code classification lookup and ISO country code normalization
- **PostgreSQL loader with upsert** -- Conflict-resolution strategy for idempotent loads using `ON CONFLICT`
- **Structured logging** -- Every pipeline run emits structured events (structlog) with timing, record counts, and error rates
- **Pipeline chaining** -- Compose pipelines from reusable stages; run stages sequentially or fan out extractors in parallel
- **Pydantic configuration** -- Type-safe, validated pipeline settings with environment variable overrides
- **Designed for testing** -- Abstract base classes and dependency injection make every component independently testable

## Quick Start

### Installation

```bash
# Clone the repository
git clone https://github.com/ShahinHasanov90/etl-pipeline-framework.git
cd etl-pipeline-framework

# Create a virtual environment
python -m venv .venv
source .venv/bin/activate

# Install in development mode
pip install -e ".[dev]"
```

### Minimal Example

```python
from etl.pipeline import Pipeline
from etl.extractors.csv_extractor import CsvExtractor
from etl.transformers.validation import ValidationTransformer
from etl.transformers.enrichment import EnrichmentTransformer
from etl.loaders.postgres_loader import PostgresLoader

pipeline = Pipeline(name="customs-declarations")

pipeline.add_extractor(CsvExtractor(
    file_path="data/declarations_2024.csv",
    delimiter=",",
    encoding="utf-8",
))

pipeline.add_transformer(ValidationTransformer(rules={
    "declaration_id": {"required": True, "type": "str"},
    "hs_code": {"required": True, "pattern": r"^\d{6,10}$"},
    "declared_value": {"required": True, "type": "float", "min": 0},
    "country_origin": {"required": True},
}))

pipeline.add_transformer(EnrichmentTransformer(
    enrich_hs_codes=True,
    normalize_countries=True,
))

pipeline.add_loader(PostgresLoader(
    connection_string="postgresql://user:pass@localhost:5432/trade_db",
    table_name="customs_declarations",
    conflict_columns=["declaration_id"],
    upsert=True,
))

result = pipeline.run()
print(result.summary())
```

## Configuration

Pipelines can be configured via YAML, environment variables, or directly in code. See `config/pipeline_config.yaml` for a full example.

```yaml
pipeline:
  name: customs-import-pipeline
  parallel_extraction: true
  batch_size: 10000
  max_retries: 3

extractors:
  - type: csv
    file_path: data/imports.csv
    delimiter: ","

transformers:
  - type: validation
    rules:
      declaration_id:
        required: true
        type: str
      hs_code:
        required: true
        pattern: "^\\d{6,10}$"
```

Environment variable overrides follow the pattern `ETL_<SECTION>__<KEY>`:

```bash
export ETL_DATABASE__CONNECTION_STRING="postgresql://..."
export ETL_PIPELINE__BATCH_SIZE=50000
```

## Performance Benchmarks

End-to-end `Pipeline.run()` wall time: CSV extraction -> `ValidationTransformer`
(rules from `config/pipeline_config.yaml`) -> `EnrichmentTransformer` ->
`PostgresLoader` upsert (`INSERT ... ON CONFLICT DO UPDATE`) into an empty,
indexed table on a local PostgreSQL server. Synthetic declarations, fixed
seed; the table is truncated before every run.

Environment: Intel Xeon @ 2.30GHz, 4 vCPU cloud VM; Python 3.13.18,
pandas 2.2.3, SQLAlchemy 2.1.10, psycopg2-binary; PostgreSQL 16.15 on the same VM
(Unix socket).

| Records | Extractors | Batch size | Runs | Median wall time | Throughput |
|---|---|---|---|---|---|
| 100,000 | 1 (CSV) | 10,000 | 5 | 19.0 s | ~5,250 rec/s |
| 1,000,000 | 1 (CSV) | 50,000 | 3 | 213.6 s | ~4,680 rec/s |
| 1,000,000 | 4 (CSV) | 50,000 | 3 | 213.9 s | ~4,670 rec/s |

Same pipeline with the loader replaced by a no-op (extract + transform only,
no database):

| Records | Extractors | Batch size | Runs | Median wall time | Throughput |
|---|---|---|---|---|---|
| 100,000 | 1 (CSV) | 10,000 | 5 | 0.44 s | ~226,000 rec/s |
| 1,000,000 | 1 (CSV) | 50,000 | 5 | 4.58 s | ~218,000 rec/s |
| 1,000,000 | 4 (CSV) | 50,000 | 5 | 4.87 s | ~206,000 rec/s |

More than 97% of end-to-end time is spent in the PostgreSQL load, which builds a
multi-row `INSERT ... ON CONFLICT` statement per batch through SQLAlchemy (no
`COPY`). Parallel extraction (4 threads) gave no speed-up in these runs.

Reproduce (the DSN needs a database the user can create a table in):

```bash
PYTHONPATH=src python benchmarks/bench_pipeline.py \
    --dsn "postgresql+psycopg2://USER@HOST:5432/DB" \
    --rows 100000 --extractors 1 --batch-size 10000 --runs 5

# extract + transform only, no database
PYTHONPATH=src python benchmarks/bench_pipeline.py --loader none --rows 1000000 --batch-size 50000 --runs 5
```

## Running Tests

```bash
pytest tests/ -v --tb=short
```

## License

MIT License. See [LICENSE](LICENSE) for details.
