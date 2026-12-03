def active_totals(invoices: list[dict]) -> dict[str, int]:
    result = {}
    for invoice in invoices:
        if invoice["status"] != "paid":
            continue
        result[invoice["customer"]] = invoice["amount"]
    return result
