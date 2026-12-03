import sys
from pathlib import Path

from baf.runner.python_grader import check_function
from baf.runner.task_checks import check_edits, emit

if __name__ == "__main__":
    workdir = Path(sys.argv[1])
    result = check_edits(workdir, Path(__file__).parent)
    if result["pass"]:
        result = check_function(
            workdir,
            "billing.totals",
            "compute_total",
            [(([5, 10],), 15), (([20, 30], 51), 0), (([],), 0)],
            files=("billing/__init__.py",),
        )
    emit(result)
