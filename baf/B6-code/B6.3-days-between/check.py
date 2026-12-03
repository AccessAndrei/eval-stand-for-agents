import sys
from pathlib import Path

from baf.runner.python_grader import check_function
from baf.runner.task_checks import emit

if __name__ == "__main__":
    emit(
        check_function(
            Path(sys.argv[1]),
            "days",
            "days_between",
            [
                (("2024-02-28", "2024-03-01"), 2),
                ((" 2000年03月01日 ", "2000年02月29日"), -1),
                (("2023-12-30", "2024年01月02日"), 3),
                (("2025-01-02", "2025-01-02"), 0),
                (("2025-02-29", "2025-03-01"), None),
                (("1900-02-29", "1900-03-01"), None),
                (("", "2024-02-29"), None),
                (("2024-02-29", "    "), None),
                (("２０２４年02月29日", "2024-03-01"), None),
                (("2024-2-09", "2024-03-01"), None),
            ],
        )
    )
