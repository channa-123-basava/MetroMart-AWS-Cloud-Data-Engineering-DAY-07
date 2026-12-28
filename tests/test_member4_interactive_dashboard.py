import csv
import json
import tempfile
import unittest
from pathlib import Path
from datetime import date
from decimal import Decimal
from src.analytics.interactive_dashboard_data import QUERIES, discover_runs, load_run, filtered_sales, sales_totals, quality_metrics

class InteractiveDashboardTests(unittest.TestCase):
    def test_complete_run_and_allowlist(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"run_1"; p.mkdir()
            (p/"analytics_summary.json").write_text(json.dumps({"kpis":{}}))
            for _,(filename,columns) in QUERIES.items():
                with (p/filename).open("w",newline="") as f:
                    w=csv.DictWriter(f,fieldnames=[*columns,"email"]); w.writeheader()
                    w.writerow(dict.fromkeys(columns,"1")|{"email":"synthetic@example.test"})
            self.assertEqual(discover_runs(tmp),[p])
            _,tables=load_run(p)
            self.assertTrue(all("email" not in r for rows in tables.values() for r in rows))
            (p/QUERIES["sales"][0]).unlink()
            self.assertEqual(discover_runs(tmp),[])
    def test_filter_and_exact_money(self):
        rows=[{"order_date":"2026-12-01","channel":"WEB","city":"Pune","order_count":Decimal(2),"total_units":Decimal(3),"gross_sales":Decimal("100.01"),"total_discount":Decimal("5.01"),"net_sales":Decimal("95.00")}]
        result=filtered_sales(rows,date(2026,12,1),date(2026,12,1),["WEB"],["Pune"])
        self.assertEqual(sales_totals(result)["net_sales"],Decimal("95.00"))
        self.assertEqual(filtered_sales(rows,date(2026,12,1),date(2026,12,1),["STORE"],["Pune"]),[])
    def test_weighted_quality_rate(self):
        rows=[dict(total_input_records=100,total_accepted_records=80,total_rejected_records=10,total_duplicate_records=10,total_late_events=2),dict(total_input_records=900,total_accepted_records=900,total_rejected_records=0,total_duplicate_records=0,total_late_events=0)]
        result=quality_metrics(rows)
        self.assertEqual(result["rejection_rate_pct"],1)
        self.assertTrue(result["reconciled"])
    def test_empty_quality(self):
        self.assertIsNone(quality_metrics([])["rejection_rate_pct"])
    def test_invalid_date_range(self):
        with self.assertRaises(ValueError):
            filtered_sales([],date(2026,12,2),date(2026,12,1),[],[])

if __name__=="__main__":
    unittest.main()
