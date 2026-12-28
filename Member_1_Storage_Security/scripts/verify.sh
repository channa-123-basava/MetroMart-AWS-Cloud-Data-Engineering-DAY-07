#!/usr/bin/env bash
set -uo pipefail
export AWS_PAGER="" AWS_REGION=ap-southeast-2 AWS_DEFAULT_REGION=ap-southeast-2
b=metromart-day07-channabasava-2026
status=0
for check in get-bucket-location get-bucket-versioning get-public-access-block get-bucket-encryption get-bucket-lifecycle-configuration; do
 echo "$check"
 aws s3api "$check" --bucket "$b" || status=1
done
for name in Ingestion Transformation Analytics; do
 role=MetroMart-$name-Role
 echo "$role"
 aws iam get-role --role-name "$role" --query 'Role.AssumeRolePolicyDocument.Statement[].Principal.Service' || status=1
 aws iam list-attached-role-policies --role-name "$role" --query 'AttachedPolicies[].PolicyName' || status=1
 aws iam list-role-policies --role-name "$role" || status=1
done
arn=$(aws iam get-role --role-name MetroMart-Analytics-Role --query Role.Arn --output text) || exit 1
for test in 'PutObject raw explicitDeny' 'GetObject curated allowed'; do
 read -r action zone expect <<< "$test"
 result=$(aws iam simulate-principal-policy --policy-source-arn "$arn" --action-names "s3:$action" --resource-arns "arn:aws:s3:::$b/$zone/test.csv" --query 'EvaluationResults[0].EvalDecision' --output text) || { status=1; echo "Simulation unavailable"; continue; }
 echo "IAM simulation $action $zone expected $expect actual $result"
 [[ "$result" == "$expect" ]] || status=1
done
echo "Command and simulation status $status. Manually review configuration and account trust in IAM."
exit "$status"
