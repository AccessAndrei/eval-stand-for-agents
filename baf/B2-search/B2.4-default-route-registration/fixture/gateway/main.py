from gateway import default_routes


def create_app(router) -> None:
    default_routes.register(router)
