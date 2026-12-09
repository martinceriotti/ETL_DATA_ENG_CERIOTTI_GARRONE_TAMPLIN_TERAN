"""Falla controlada para demostrar reintentos y repair run del Job.

El Job tiene el parámetro `fail_at`; cada tarea recibe su propio nombre en `task_name`.
Si coinciden, la tarea falla antes de escribir nada. En el repair run se vacía `fail_at`
y sólo se re-ejecutan la tarea fallida y las que dependen de ella.
"""

from __future__ import annotations


class InjectedFailure(RuntimeError):
    """Falla pedida a propósito con el parámetro `fail_at`."""


def maybe_fail(task_name: str | None, fail_at: str | None) -> None:
    task = (task_name or "").strip()
    targets = {t.strip() for t in (fail_at or "").split(",") if t.strip()}
    if task and task in targets:
        raise InjectedFailure(
            f"Falla inyectada en '{task}' (parámetro fail_at). "
            "Para continuar: Repair run con fail_at vacío."
        )
