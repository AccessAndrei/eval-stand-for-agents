import sys
from pathlib import Path

from baf.runner.python_grader import check_function
from baf.runner.task_checks import emit

if __name__ == "__main__":
    emit(
        check_function(
            Path(sys.argv[1]),
            "normalize",
            "merge_ranges",
            [
                (([],), []),
                (([[6, 8], [2, 2], [1, 4], [5, 5]],), [[1, 8]]),
                (([[-3, -2], [0, 1], [0, 1]],), [[-3, -2], [0, 1]]),
                (([[9, 9], [-15, 10], [3, 8], [11, 11]],), [[-15, 11]]),
            ],
        )
    )
