import unittest

from billing.report import summarize
from billing.totals import calc_total


class TotalTest(unittest.TestCase):
    def test_discount(self) -> None:
        self.assertEqual(calc_total([10, 20], 5), 25)

    def test_report(self) -> None:
        self.assertEqual(summarize([1, 4]), {"total": 5})
