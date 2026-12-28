"""Only evaluates the exact action, ARN and prefix forms used in this bundle."""
from pathlib import Path
import json, fnmatch
root=Path(__file__).resolve().parents[1]
bucket='arn:aws:s3:::metromart-day07-channabasava-2026'
def decision(role,action,zone):
    statements=json.loads((root/'infrastructure/iam'/f'{role}.json').read_text())['Statement']
    resource=bucket if action=='ListBucket' else bucket+'/'+zone+'/sample.csv'
    result='implicitDeny'
    for s in statements:
        actions=s['Action'] if isinstance(s['Action'],list) else [s['Action']]
        if 's3:'+action not in actions or not fnmatch.fnmatchcase(resource,s['Resource']):
            continue
        if 'Condition' in s and not fnmatch.fnmatchcase(zone+'/',s['Condition']['StringLike']['s3:prefix']):
            continue
        if s['Effect']=='Deny':
            return 'explicitDeny'
        result='allowed'
    return result
lines=['Local Sydney policy check | no AWS calls','role,zone,action,expected,actual,status']
errors=0
for role,allowed in {'Ingestion':{'raw:PutObject'},'Transformation':{'raw:ListBucket','raw:GetObject','curated:PutObject','quarantine:PutObject'},'Analytics':{'curated:ListBucket','curated:GetObject'}}.items():
    for zone in ['raw','curated','quarantine','raw_backup']:
        for action in ['ListBucket','GetObject','PutObject','DeleteObject','DeleteObjectVersion']:
            expected='allowed' if zone+':'+action in allowed else 'implicitDeny'
            if role=='Analytics' and zone=='raw' and action in ('PutObject','DeleteObject','DeleteObjectVersion'):
                expected='explicitDeny'
            actual=decision(role,action,zone)
            errors+=actual!=expected
            lines.append(','.join([role,zone,action,expected,actual,'PASS' if actual==expected else 'FAIL']))
lines.append(f'{len(lines)-2} checks, {errors} failures')
(root/'reports/local.txt').write_text('\n'.join(lines)+'\n')
print(lines[-1])
raise SystemExit(bool(errors))
