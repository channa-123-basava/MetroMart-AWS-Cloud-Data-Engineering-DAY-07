# Member 4 — Interactive analytics extension

This addition reads seven CSV query outputs and the summary JSON from a complete local pipeline run. It does not overwrite the original analytics code or static dashboard. It adds date/channel/city filters, exact decimal sales KPI aggregation, reconciliation visualisation, inventory/delivery/stream output inspection, a weighted quality alert with adjustable threshold, and partition scan estimates. Only allowlisted aggregate columns appear in tables and downloads.

## Run from repository root

```cmd
python -m pip install -r requirements-member4-dashboard.txt
python scripts\run_members_1_to_4.py
python -m pytest tests/test_member4_interactive_dashboard.py -v
python -m streamlit run member4_dashboard.py
```

Select a generated run in the sidebar. Sales filters apply only to sales. The Products tab sorts the existing revenue-ranked top ten, not the complete product universe. Operations alert is a local simulation, not a live CloudWatch alarm. Scan proxies are local file sizes, not actual billed Athena bytes. The team pipeline remains responsible for ingestion, curated Parquet and query generation. The dashboard uses no credentials and makes no AWS calls.
