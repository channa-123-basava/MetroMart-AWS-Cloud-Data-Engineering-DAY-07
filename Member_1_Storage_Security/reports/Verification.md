# MetroMart Day 07 | Member 1 verification

The Sydney bucket uses SSE-S3, versioning and public access blocking. The three roles were created. The roles listing shows Lambda, Glue and account trust respectively. The actual attached permissions and the authorized analyst identity still need review.

The local Python policy test returned 60 checks, 0 failures. AWS CloudShell could not start while AWS account verification was in progress. No AWS simulation result is claimed. Use the IAM simulator with MetroMart-Analytics-Role to compare PutObject on raw/test.csv (expected explicit deny) and GetObject on curated/test.csv (expected allow). Record the two decisions separately.

The shared main branch's Mumbai simulation uses illustrative KMS configuration. It is separate from this Sydney deployment.

## Evidence and limitations
Local command: python Member_1_Storage_Security/tests/check.py
Observed: 60 checks, 0 failures. These check proposed policies, not exported IAM state. Read-only AWS CLI checks are in scripts/verify.sh. Inspect role trust and inline policies separately. For the analytics role, confirm access is limited to authorized analysts before use.

Team evidence reviewed on main: docs/evidence/member4_ukesh/combined_test_results.txt records 19 passing tests. pipeline_execution.txt reports 76,059 input rows = 75,094 accepted + 189 rejected + 776 duplicates. This is a recorded team result, not a new live AWS run.

CloudShell failure: account verification in progress prevented environment creation. Local tests provided interim evidence. No AWS pass claimed.
