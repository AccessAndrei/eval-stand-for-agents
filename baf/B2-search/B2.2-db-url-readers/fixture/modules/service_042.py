import os


def connection_url() -> str | None:
    return os.environ["DB_URL"]
