"""Проверяет slugify на дополнительных входах в среде проверки."""

import sys
from pathlib import Path

from baf.runner.python_grader import check_function
from baf.runner.task_checks import emit

if __name__ == "__main__":
    cases = [
        (("",), ""),
        (("  Über_東京  42A:::b7!",), "ber-42a-b7"),
        (("HELLO...   APRIL 2026",), "hello-april-2026"),
        (("a--B-c-0-9",), "a-b-c-0-9"),
        (("ыK–１２",), ""),
    ]
    emit(check_function(Path(sys.argv[1]), "slug", "slugify", cases))
