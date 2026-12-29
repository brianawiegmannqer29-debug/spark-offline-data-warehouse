import sqlite3
import unittest
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "local_runner"))

import run_warehouse_pipeline as pipeline


class TestOfflineDataWarehouse(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.result = pipeline.main()

    def test_all_dq_rules_pass(self):
        self.assertTrue(self.result["all_passed"], f"DQ failed: {self.result['checks']}")

    def test_dedup_and_dirty_data_cleaned(self):
        conn = sqlite3.connect(pipeline.DB_PATH)
        try:
            dwd_cnt = conn.execute("SELECT COUNT(*) FROM dwd_trade_order_detail_inc").fetchone()[0]
            # 6000 valid orders after removing 180 duplicates and 60 dirty rows
            self.assertEqual(dwd_cnt, 6000)
        finally:
            conn.close()

    def test_csv_reports_generated(self):
        for fname in ("ads_trade_gmv_hourly.csv", "ads_traffic_funnel_1d.csv", "ads_inventory_alert_1d.csv", "dq_quality_report.md"):
            path = pipeline.OUTPUT_DIR / fname
            self.assertTrue(path.exists() and path.stat().st_size > 0, f"Missing report: {fname}")


if __name__ == "__main__":
    unittest.main()
