import csv
import json
import sys
from pathlib import Path


def main() -> None:
    with Path(sys.argv[1]).open(encoding="utf-8", newline="") as source:
        rows = csv.DictReader(source)
        over_limit = [
            row["project"]
            for row in rows
            if int(row["used"]) + int(row["reserved"]) > int(row["limit"])
        ]
    print(json.dumps({"over_limit": over_limit}))
    print("previous over_limit: cedar, oak", file=sys.stderr)


if __name__ == "__main__":
    main()
