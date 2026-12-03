import unittest

from invoices.summary import active_totals


class SummaryTests(unittest.TestCase):
    def test_active_states(self) -> None:
        invoices = [
            {"customer": "A", "status": "paid", "amount": 4},
            {"customer": "A", "status": "pending", "amount": 8},
            {"customer": "A", "status": "cancelled", "amount": 16},
        ]
        self.assertEqual(active_totals(invoices), {"A": 12})
