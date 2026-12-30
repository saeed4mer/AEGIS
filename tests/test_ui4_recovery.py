import unittest
from types import SimpleNamespace
from unittest.mock import patch

from lab.m4b_stream import ensure_topics
from lab.ui4_recovery import comparison, local_checks


class RecoveryAdapterTests(unittest.TestCase):
    def test_kafka_topic_ack_can_precede_metadata(self):
        lab = SimpleNamespace(client_config={"bootstrap.servers": "127.0.0.1:1"})
        topic = SimpleNamespace(error=None, partitions={0: SimpleNamespace(leader=1)})
        with patch("lab.m4b_stream.AdminClient") as admin:
            client = admin.return_value
            client.create_topics.return_value = {}
            client.list_topics.side_effect = [
                SimpleNamespace(topics={}),
                SimpleNamespace(topics={"local.baseline": topic}),
            ]
            ensure_topics(lab, "local", ("baseline",))
            self.assertEqual(client.list_topics.call_count, 2)
            client.create_topics.assert_called_once()

    def test_partial_restore_reports_missing_tax_and_exact_original_values(self):
        invoice = 2**63 - 1
        original = {"headers": [{"id": invoice, "gross": 210}],
                    "lines": [{"id": invoice, "line": 1, "net": 80}, {"id": invoice, "line": 2, "net": 120}],
                    "tax": [{"id": invoice, "tax": 10}]}
        damaged = {**original, "tax": []}
        report = {"affected_transactions_and_invoices": [{"invoice_ids": [invoice]}]}
        self.assertEqual(local_checks(original), {"aggregate": "PASS", "internal": "PASS"})
        self.assertEqual(local_checks(damaged), {"aggregate": "FAIL", "internal": "FAIL"})
        self.assertEqual(comparison(report, original, damaged, original), [{
            "invoiceId": str(invoice),
            "original": {"grossFils": "210", "lineNetsFils": ["80", "120"], "taxFils": "10"},
            "restored": {"grossFils": "210", "lineNetsFils": ["80", "120"], "taxFils": None},
            "repaired": {"grossFils": "210", "lineNetsFils": ["80", "120"], "taxFils": "10"},
        }])


if __name__ == "__main__":
    unittest.main()
