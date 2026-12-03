import os


def connection_url() -> str | None:
    return os.environ.get("DB_URL")
