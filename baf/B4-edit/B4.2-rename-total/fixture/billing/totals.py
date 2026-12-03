def calc_total(amounts: list[int], discount: int = 0) -> int:
    return max(0, sum(amounts) - discount)
