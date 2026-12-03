import sys
from pathlib import Path

from baf.runner.python_grader import check_function
from baf.runner.task_checks import emit

LOG = (
    "2026-04-01T10:40:00Z INFO start job\n"
    "2026-04-01T11:00:00Z ERROR stop\n"
    "2026-04-01T10:59:59Z ERROR сбой\n"
    "2026-04-01T11:01:00Z WARN retry\n"
)
INVALID_LOG = (
    "2025-02-29T00:00:00Z INFO date\n"
    "2026-01-01T24:00:00Z INFO hour\n"
    "2026-01-01T09:00:00Z ERROR    \n"
    "2026-01-01T10:00:00+00:00 INFO offset\n"
    "2026-01-01T11:00:00Z DEBUG level\n"
    "bad line\n"
)

if __name__ == "__main__":
    emit(
        check_function(
            Path(sys.argv[1]),
            "parse_logs",
            "parse_logs",
            [
                (("",), {}),
                (
                    (LOG,),
                    {
                        "2026-04-01T10:00Z": {"total": 2, "errors": 1},
                        "2026-04-01T11:00Z": {"total": 2, "errors": 1},
                    },
                ),
                (
                    (INVALID_LOG + "2024-02-29T18:10:00Z	INFO	scheduled",),
                    {
                        "2024-02-29T18:00Z": {"total": 1, "errors": 0},
                    },
                ),
            ],
        )
    )
