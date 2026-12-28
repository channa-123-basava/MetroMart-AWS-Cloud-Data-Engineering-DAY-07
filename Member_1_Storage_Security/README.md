# MetroMart | Member 1 · Storage and access review

Region: ap-southeast-2 (Sydney). Bucket: metromart-day07-channabasava-2026.

The console screenshots show raw, quarantine and curated prefixes, versioning enabled, Block Public Access on and SSE-S3 as the default. A filtered incomplete multipart upload cleanup rule is enabled. Verify the seven-day threshold in rule details.

IAM lists the ingestion role for Lambda, transformation role for Glue and analytics role for the account. The role list alone does not establish attached policies, analyst-specific trust or successful execution. Check these before handover. Never commit credentials or unredacted account screenshots.

## Reproduce
Run `python tests/check.py` from this folder. No credentials or packages required. The JSON files reproduce the proposed Sydney policies in the walkthrough. They are not exports from AWS. Results under reports distinguish local checks from AWS simulation.

For AWS evidence upload scripts/verify.sh to the authorized account's CloudShell. Run `bash verify.sh | tee verification.txt`. Review output before sharing. This reads configuration and requests IAM simulations only. No S3 objects are uploaded. Missing permissions leave checks unresolved. Compare each role with its matching policy and inspect trust. Confirm the analyst identity with the account owner.

See documentation/Member1.md for handover and recovery. Keep the team's main configuration separate.
