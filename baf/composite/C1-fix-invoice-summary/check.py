import sys
from pathlib import Path

from baf.runner.python_grader import check_function
from baf.runner.task_checks import check_unchanged, emit

if __name__ == "__main__":
    workdir = Path(sys.argv[1])
    result = check_unchanged(workdir, Path(__file__).parent, ("test_summary.py",))
    if result["pass"]:
        result = check_function(
            workdir,
            "invoices.summary",
            "active_totals",
            [
                (([],), {}),
                (
                    (
                        [
                            {"customer": "A", "status": "pending", "amount": 0},
                            {"customer": "B", "status": "cancelled", "amount": 8},
                            {"customer": "C", "status": "refunded", "amount": -2},
                            {"customer": "A", "status": "paid", "amount": 4},
                            {"customer": "A", "status": "pending", "amount": 3},
                        ],
                    ),
                    {"A": 7, "C": -2},
                ),
                (([{"customer": "A", "status": "pending", "amount": 0}],), {"A": 0}),
            ],
            files=("invoices/__init__.py",),
        )
    emit(result)
