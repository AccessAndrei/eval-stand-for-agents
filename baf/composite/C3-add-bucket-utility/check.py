import sys
from pathlib import Path

from baf.runner.python_grader import check_function, run_unittest
from baf.runner.task_checks import check_artifacts, emit

EMPTY_BUCKETS = "def bucketize(values, width):\n    return {}\n"

if __name__ == "__main__":
    workdir = Path(sys.argv[1])
    result = check_artifacts(workdir, Path(__file__).parent)
    if result["pass"]:
        cases = [
            (([], 5), {}),
            (([-11, -10, -1, 0, 9, 10], 10), {"-20": 1, "-10": 2, "0": 2, "10": 1}),
            (([1, 2, 2, 3, 5], 1), {"1": 1, "2": 2, "3": 1, "5": 1}),
        ]
        result = check_function(workdir, "buckets", "bucketize", cases)
    if result["pass"]:
        result = run_unittest(
            workdir,
            "buckets",
            "test_buckets",
            min_tests=3,
            failing_module_source=EMPTY_BUCKETS,
        )
    emit(result)
