def register(router) -> None:
    router.get("/healthz", lambda: "debug")
