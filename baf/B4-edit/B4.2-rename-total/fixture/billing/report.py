from billing.totals import calc_total


def summarize(amounts: list[int]) -> dict[str, int]:
    return {"total": calc_total(amounts)}
