"""Чтение присваиваний из локального файла .env."""

import re

ASSIGNMENT = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$")


def assignments(lines: list[str]) -> dict[str, str]:
    values = {}
    for line in lines:
        match = ASSIGNMENT.match(line)
        if not match:
            continue
        key, value = match.groups()
        if key in values:
            raise ValueError("Повторяющийся ключ .env требует явного исправления")
        value = value.strip()
        if value[:1] in {'"', "'"}:
            quoted = re.fullmatch(r"""(["'])(.*?)\1(?:\s+#.*)?""", value)
            if quoted is None:
                raise ValueError("Неоднозначная строка .env")
            value = quoted[2]
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
        values[key] = value
    return values
