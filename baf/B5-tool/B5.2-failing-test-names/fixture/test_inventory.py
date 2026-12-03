import unittest

from inventory import in_stock


class InventoryTest(unittest.TestCase):
    def test_item_01(self) -> None:
        self.assertEqual(in_stock(1), 12)

    def test_item_02(self) -> None:
        self.assertEqual(in_stock(2), 1)

    def test_item_03(self) -> None:
        self.assertEqual(in_stock(3), 5)

    def test_item_04(self) -> None:
        self.assertEqual(in_stock(4), 9)

    def test_item_05(self) -> None:
        self.assertEqual(in_stock(5), 11)

    def test_item_06(self) -> None:
        self.assertEqual(in_stock(6), 2)

    def test_item_07(self) -> None:
        self.assertEqual(in_stock(7), 8)

    def test_item_08(self) -> None:
        self.assertEqual(in_stock(8), 6)

    def test_item_09(self) -> None:
        self.assertEqual(in_stock(9), 5)

    def test_item_10(self) -> None:
        self.assertEqual(in_stock(10), 3)

    def test_item_11(self) -> None:
        self.assertEqual(in_stock(11), 11)

    def test_item_12(self) -> None:
        self.assertEqual(in_stock(12), 13)

    def test_item_13(self) -> None:
        self.assertEqual(in_stock(13), 17)

    def test_item_14(self) -> None:
        self.assertEqual(in_stock(14), 14)

    def test_item_15(self) -> None:
        self.assertEqual(in_stock(15), 7)

    def test_item_16(self) -> None:
        self.assertEqual(in_stock(16), 20)

    def test_item_17(self) -> None:
        self.assertEqual(in_stock(17), 20)

    def test_item_18(self) -> None:
        self.assertEqual(in_stock(18), 18)

    def test_item_19(self) -> None:
        self.assertEqual(in_stock(19), 24)

    def test_item_20(self) -> None:
        self.assertEqual(in_stock(20), 22)
