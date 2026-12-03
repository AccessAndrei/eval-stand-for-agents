from billing.totals import calc_total


def total_text(amounts: list[int]) -> str:
    return str(calc_total(amounts))
