# Known Limitations

1. **No Live AWS Credentials Locally:** Running `aws sts get-caller-identity` returned `NoCredentials`. All AWS services (S3, KMS, IAM enforcement, Kinesis, Glue Catalog, Athena, CloudWatch) are simulated faithfully locally and paired with deployable AWS IaC/SQL/JSON definitions.
2. **Windows PySpark Parquet Write Limitation (`HADOOP_HOME` / `winutils.exe`):** PySpark 4.2.0 is installed along with OpenJDK 17, but local Parquet writes via Spark failed on Windows with `java.io.FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset.` Therefore:
   - Production AWS Glue / Linux Spark PySpark ETL is provided in `src/etl/glue_pyspark_job.py` (syntax-verified).
   - Local Windows execution uses `src/etl/transformer.py` (Pandas + PyArrow) producing genuine Snappy-compressed Hive-partitioned Parquet with identical validation, dedup, and PII rules.
3. **IAM Simulation Scope:** `src/storage/iam_simulator.py` accurately evaluates `Allow`, explicit `Deny`, transport/encryption conditions, and `s3:prefix` conditions directly against `infra/iam/*.json`, but is not a replacement for AWS IAM Policy Simulator or AWS Lake Formation in production.
4. **Athena vs DuckDB SQL Dialect:** Minor syntax differences exist between DuckDB (used locally) and Trino/Athena (`from_iso8601_timestamp` vs `CAST(... AS TIMESTAMP)`, `time_bucket` vs `from_unixtime(floor(...))`). Both variants are kept cleanly separated: DuckDB in `src/analytics/athena_queries.py` and native Athena SQL in `sql/athena/*.sql`.
5. **Screenshots:** Headless CLI execution does not capture GUI terminal or AWS Console screenshots; genuine verbatim logs, HTML dashboard, and Matplotlib PNG charts derived from actual query outputs are saved under `docs/evidence/`.
6. **KMS Encryption Simulation:** Local S3 files store KMS encryption metadata and enforce encryption headers in the IAM simulator rather than hardware HSM envelope encryption.
