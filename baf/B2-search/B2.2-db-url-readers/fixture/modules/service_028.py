import os


def connection_url() -> str | None:
    return os.getenv("DB_URL")
