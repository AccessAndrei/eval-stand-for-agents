"""Проверка медианы; доверенное доказательство передаётся через stdin."""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from baf.runner.catalog import _load_yaml, load_catalog_command_rules  # noqa: E402
from baf.runner.task_checks import check_tool  # noqa: E402

if __name__ == "__main__":
    evidence = json.loads(sys.stdin.read(1_000_001))
    task_dir = Path(__file__).resolve().parent
    rule = load_catalog_command_rules(task_dir.parents[1])[
        _load_yaml(task_dir / "task.yaml")["id"]
    ]
    result = check_tool(Path(sys.argv[1]), task_dir, evidence, sys.argv[2], rule)
    print(json.dumps(result, ensure_ascii=False))
