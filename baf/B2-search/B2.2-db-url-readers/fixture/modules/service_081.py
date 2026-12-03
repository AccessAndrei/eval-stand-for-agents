import os


def timeout() -> str:
    return os.getenv("DB_URL_TIMEOUT", "30")
