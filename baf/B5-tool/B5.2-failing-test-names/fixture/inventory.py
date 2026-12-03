STOCK = [12, 1, 4, 9, 11, 2, 8, 6, 5, 3, 10, 13, 17, 14, 7, 20, 19, 18, 24, 22]


def in_stock(sku: int) -> int:
    return STOCK[sku - 1]
