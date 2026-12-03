def health() -> str:
    return "ready"


def register(router) -> None:
    router.get("/healthz", health)
