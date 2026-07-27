import unittest

from checker import classify_previous_state


class CheckerClassificationTests(unittest.TestCase):
    def test_skip_when_all_rows_were_already_processed(self):
        state = {
            "file_name": "MART_CUSTOMER_S001_20260710.csv",
            "file_status": "CHECKED",
            "total_records": 10,
            "records_success": 10,
            "records_failed": 0,
        }
        action = classify_previous_state(state)
        self.assertEqual(action["action"], "SKIP")
        self.assertIn("fully processed", action["reason"])

    def test_retry_when_previous_attempt_had_failures(self):
        state = {
            "file_name": "MART_CUSTOMER_S001_20260710.csv",
            "file_status": "FAILED",
            "total_records": 10,
            "records_success": 5,
            "records_failed": 5,
        }
        action = classify_previous_state(state)
        self.assertEqual(action["action"], "RETRY")
        self.assertIn("failed", action["reason"])

    def test_process_when_no_completed_state_exists(self):
        state = {
            "file_name": "MART_CUSTOMER_S001_20260710.csv",
            "file_status": "VALIDATED",
            "total_records": 10,
            "records_success": 0,
            "records_failed": 0,
        }
        action = classify_previous_state(state)
        self.assertEqual(action["action"], "PROCESS")
        self.assertIn("processing file", action["reason"])


if __name__ == "__main__":
    unittest.main()
