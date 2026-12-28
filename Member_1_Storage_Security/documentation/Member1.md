# Day 07 | Channabasava | Storage and security

## Individual contribution
I created the Sydney S3 bucket and separated incoming, rejected and validated data. I enabled versioning for recovery, checked public access blocking and verified SSE-S3. I configured cleanup of incomplete raw uploads and created three policies and roles. The analytics description initially failed because pasted text included formatting and an emoji. I replaced it with plain text and creation succeeded.

## Handover
Use s3://metromart-day07-channabasava-2026/ in ap-southeast-2. Use synthetic data only.

- Charan: write unique raw/source=orders/ingest_date=YYYY-MM-DD/run_id=ID/orders.csv keys. The Lambda trust does not authenticate local Python. Versioning preserves history but does not prevent overwrites.
- Premchand: list raw/ with the trailing slash, read inputs and route failures to quarantine/run_id=ID/ with reason codes. Partition curated/orders/ by order_date for daily queries. Verify Glue logs, script, temporary and output permissions before running.
- Siddiq: query curated/ only. Confirm the authorized identity and restrict trust accordingly. Athena needs catalog, query execution and a separate authorized result location. The Sydney draft does not grant those permissions.
- Ukesh: capture run IDs and counts. For recovery retrieve the required raw version with an authorized recovery identity, reprocess into a fresh run, reconcile counts and sales against the ledger before publishing. Do not count a repeated run twice.

## Test and configuration review
60 local decisions passed across three proposed role policies, four prefixes and five operations. The raw_backup prefix checks for accidental overreach. The independent main-branch simulator denied raw PutObject and allowed curated GetObject for analytics_readonly. It uses a separate Mumbai example bucket. Neither test establishes live effective permissions. The simulator result under reports/team.txt can be reproduced from repository root with:

```cmd
python -c "from src.storage.iam_simulator import IAMPolicySimulator; s=IAMPolicySimulator(); print(s.evaluate('analytics_readonly','s3:PutObject','raw/test.csv')); print(s.evaluate('analytics_readonly','s3:GetObject','curated/test.csv'))"
```

## KMS and cost review
The actual default is SSE-S3. A Bucket Key flag does not establish SSE-KMS. The team's infra/kms/kms_key_policy.json includes ACCOUNT_ID_PLACEHOLDER, different role names and broad ingestion decrypt rights. Do not deploy unchanged. For a future migration use a Sydney key, verified role ARNs and a separate authorized key administrator. Scope data key generation to writers, decrypt to readers and multipart writers when required. Restrict use to S3 and intended encryption contexts. Test before enforcing KMS uploads. Account for key and API costs. Older versions also consume storage. No retention deletion is proposed.

## Five-minute team demo outline
0–1 min: explain duplicate and malformed retail events. Show the three prefixes.
1–2 min: show versioning, SSE-S3, public block and lifecycle scope.
2–3 min: show role trust and permissions. Explain how an analyst reads clean orders.
3–4 min: run the local check. Compare the raw denial and curated read. Label simulations clearly.
4–5 min: show team reconciliation results if available, demonstrate replay and explain remaining AWS checks.
