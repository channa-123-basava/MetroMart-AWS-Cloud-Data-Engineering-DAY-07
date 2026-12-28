# Member 2 – Data Ingestion Engineer

## Responsibilities Implemented
- Deterministic synthetic dataset generator (`src/ingestion/data_generator.py`) producing 22,000 orders, ~21,300+ payments, 6,000+ inventory events, ~18,700+ delivery events, 2,500+ synthetic customers (`@example.com`), and 6,000 NDJSON stream events with realistic data imperfections.
- Machine-readable data contracts (`config/data_contracts.yaml`) and schema-drift validator (`src/ingestion/contracts.py`) detecting breaking column renames/removals while accepting backward-compatible additive columns (Extensions B & D).
- Durable SQLite ingestion ledger (`src/ingestion/ingestion_ledger.py`) storing file SHA-256 checksums, processing statuses, seen stream `event_id` keys, and per-source high watermarks.
- Batch CSV ingestion (`src/ingestion/batch_ingestion.py`) landing raw files immutably, preventing duplicate file replay via SHA-256 checksum matching, and quarantining schema-drift files.
- Reproducible Kinesis-equivalent streaming simulator (`src/ingestion/stream_ingestion.py`) preserving `event_time` and `ingestion_time`, maintaining durable shard/sequence checkpoints, identifying late events against watermark/lookback policy, deduplicating by `event_id`, and quarantining malformed JSON / missing ID / invalid timestamp / unknown event types with reason codes.
- Ready-to-deploy AWS Lambda handler (`src/ingestion/kinesis_lambda_handler.py`).

## Evidence & Tests
- Unit tests: `tests/test_member2_ingestion.py`
- Evidence folder: `docs/evidence/member2/`
