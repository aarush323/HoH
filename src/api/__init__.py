"""Early Signal FastAPI gateway (LLD §8).

Public entry point: :func:`src.api.main.create_app` and the ASGI ``app`` object
used by uvicorn (``uvicorn src.api.main:app``).
"""

from __future__ import annotations

__all__ = ["app", "create_app"]


def __getattr__(name: str):  # lazy: keeps `import src.api` side-effect free
    if name in __all__:
        from . import main

        return getattr(main, name)
    raise AttributeError(name)
