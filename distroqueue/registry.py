"""Task registry: maps a task name (string, as stored on a Job) to the
Python callable a worker should run. Mirrors Celery's `@app.task` — a
decorator, not a dotted import path resolved from job payloads, so a job
can never specify arbitrary code to import and run, and `registered_tasks()`
gives you a single place to see everything a worker knows how to do.
"""

from __future__ import annotations

from typing import Any, Callable

_REGISTRY: dict[str, Callable[..., Any]] = {}


def task(name: str | None = None) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        key = name or fn.__name__
        if key in _REGISTRY:
            raise ValueError(f"task '{key}' is already registered")
        _REGISTRY[key] = fn
        return fn

    return decorator


def get_task(name: str) -> Callable[..., Any]:
    try:
        return _REGISTRY[name]
    except KeyError:
        raise KeyError(f"no task registered under name '{name}'") from None


def registered_tasks() -> list[str]:
    return sorted(_REGISTRY)
