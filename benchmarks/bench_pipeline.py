"""Reproducible end-to-end throughput benchmark for the ETL pipeline.

Measures exactly what the README table reports: wall time of
``Pipeline.run()`` for CSV extraction -> ValidationTransformer ->
EnrichmentTransformer -> PostgresLoader (upsert, ON CONFLICT) into a real
PostgreSQL table.

Input data is synthetic and deterministic (fixed seed). The target table is
truncated before every run so every run inserts the same rows into an empty
table.

Usage::

    PYTHONPATH=src python benchmarks/bench_pipeline.py \
        --dsn postgresql://postgres@/bench?host=/tmp/pg&port=5432 \
        --rows 100000 --extractors 1 --batch-size 10000 --runs 5

Use ``--loader none`` to measure extract + transform only (no database).
"""

from __future__ import annotations

import argparse
import logging
import platform
import statistics
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd
import structlog

from etl.extractors.csv_extractor import CsvExtractor
from etl.loaders.base import BaseLoader
from etl.pipeline import Pipeline
from etl.transformers.enrichment import EnrichmentTransformer
from etl.transformers.validation import ValidationTransformer

SEED = 42

# Same rules as config/pipeline_config.yaml
RULES = {
    "declaration_id": {"required": True, "type": "str", "min_length": 5, "max_length": 20},
    "hs_code": {"required": True, "pattern": r"^\d{6,10}$"},
    "declared_value": {"required": True, "type": "float", "min": 0, "max": 999999999},
    "weight_kg": {"required": False, "type": "float", "min": 0},
    "country_origin": {"required": True, "min_length": 2, "max_length": 50},
    "currency": {
        "required": True,
        "allowed": ["USD", "EUR", "GBP", "AZN", "TRY", "RUB", "CNY", "JPY"],
    },
}

COUNTRIES = ["US", "DE", "CN", "TR", "AZ", "RU", "GE", "Germany", "China", "TURKIYE", "UAE", "KZ"]
CURRENCIES = ["USD", "EUR", "GBP", "AZN", "TRY", "RUB", "CNY", "JPY"]

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS bench_declarations (
    declaration_id text PRIMARY KEY,
    hs_code text,
    declared_value double precision,
    weight_kg double precision,
    country_origin text,
    country_destination text,
    currency text,
    hs_chapter text,
    hs_chapter_description text,
    country_origin_iso3 text,
    country_origin_name text,
    country_destination_iso3 text,
    country_destination_name text
)
"""


class NullLoader(BaseLoader):
    """Discards batches; used with --loader none."""

    def load(self, df: pd.DataFrame) -> int:
        return len(df)


def make_frame(n: int, seed: int = SEED) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    hs_chapters = rng.integers(1, 98, size=n)
    hs_rest = rng.integers(0, 10_000, size=n)
    return pd.DataFrame(
        {
            "declaration_id": [f"DCL{i:010d}" for i in range(n)],
            "hs_code": [f"{c:02d}{r:04d}" for c, r in zip(hs_chapters, hs_rest)],
            "declared_value": np.round(rng.lognormal(9, 1.5, size=n), 2),
            "weight_kg": np.round(rng.lognormal(6, 1.2, size=n), 3),
            "country_origin": rng.choice(COUNTRIES, size=n),
            "country_destination": rng.choice(COUNTRIES, size=n),
            "currency": rng.choice(CURRENCIES, size=n),
        }
    )


def write_csvs(df: pd.DataFrame, parts: int, directory: Path) -> list[Path]:
    paths = []
    for i, chunk in enumerate(np.array_split(np.arange(len(df)), parts)):
        p = directory / f"part_{i}.csv"
        df.iloc[chunk].to_csv(p, index=False)
        paths.append(p)
    return paths


def build_pipeline(paths, batch_size, loader) -> Pipeline:
    pipe = Pipeline(
        name="bench",
        batch_size=batch_size,
        parallel_extraction=len(paths) > 1,
        max_workers=len(paths),
    )
    for p in paths:
        pipe.add_extractor(
            CsvExtractor(p, dtype_overrides={"hs_code": str, "declaration_id": str})
        )
    pipe.add_transformer(ValidationTransformer(rules=RULES))
    pipe.add_transformer(EnrichmentTransformer())
    pipe.add_loader(loader)
    return pipe


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=100_000)
    ap.add_argument("--extractors", type=int, default=1)
    ap.add_argument("--batch-size", type=int, default=10_000)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--loader", choices=["postgres", "none"], default="postgres")
    ap.add_argument("--dsn", default="postgresql://postgres@localhost:5432/postgres")
    args = ap.parse_args()

    structlog.configure(wrapper_class=structlog.make_filtering_bound_logger(logging.ERROR))

    if args.loader == "postgres":
        from sqlalchemy import create_engine, text

        from etl.loaders.postgres_loader import PostgresLoader

        engine = create_engine(args.dsn)
        with engine.begin() as conn:
            conn.execute(text(TABLE_DDL))
            pg_version = conn.execute(text("SHOW server_version")).scalar()
    else:
        pg_version = None

    df = make_frame(args.rows)
    times = []
    with tempfile.TemporaryDirectory() as tmp:
        paths = write_csvs(df, args.extractors, Path(tmp))
        for run in range(args.runs):
            if args.loader == "postgres":
                with engine.begin() as conn:
                    conn.execute(text("TRUNCATE bench_declarations"))
                loader = PostgresLoader(
                    args.dsn,
                    "bench_declarations",
                    conflict_columns=["declaration_id"],
                    upsert=True,
                )
            else:
                loader = NullLoader()
            pipe = build_pipeline(paths, args.batch_size, loader)
            t0 = time.perf_counter()
            result = pipe.run()
            elapsed = time.perf_counter() - t0
            if not result.success:
                raise SystemExit(f"pipeline failed: {result.errors}")
            assert result.records_loaded == args.rows, result.summary()
            times.append(elapsed)
            print(f"run {run + 1}: {elapsed:.3f}s  ({args.rows / elapsed:,.0f} rec/s)")
            if args.loader == "postgres":
                loader.dispose()

    med = statistics.median(times)
    print("---")
    print(f"python {platform.python_version()}, pandas {pd.__version__}, postgres {pg_version}")
    print(
        f"rows={args.rows:,} extractors={args.extractors} batch_size={args.batch_size:,} "
        f"loader={args.loader} runs={args.runs}"
    )
    print(f"median wall time: {med:.3f}s  -> {args.rows / med:,.0f} rec/s")
    print(f"min/max: {min(times):.3f}s / {max(times):.3f}s")


if __name__ == "__main__":
    main()
