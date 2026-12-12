# Changelog

## [Unreleased]
### Changed
- Throughput figures are now measured with `benchmarks/bench_pipeline.py`
  (fixed-seed synthetic data, local PostgreSQL 16). The earlier "86K
  records/sec sustained throughput" figure under 1.1.0 was not reproducible:
  measured end-to-end throughput with the PostgreSQL upsert loader is about
  4,700-5,300 records/sec on a 4 vCPU VM (see README).

## [1.1.0] - 2026-01-15
### Added
- Parallel extraction with ThreadPoolExecutor
- HS code enrichment transformer (70+ chapters)
- ISO country code normalization

### Changed
- PostgreSQL loader refactored for ON CONFLICT upsert support
- Batch size optimization (throughput figure withdrawn, see Unreleased)

## [1.0.0] - 2025-08-01
### Added
- Initial release: Pipeline with extract-transform-load stages
- CSV and database extractors
- Validation transformer with configurable rules
- Structured logging via structlog
