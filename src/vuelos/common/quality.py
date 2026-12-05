"""Resultados de controles de calidad y regla de corte. Sin Spark."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

ERROR = "error"  # si no pasa, la tarea falla y no corre lo que depende de ella
WARN = "warn"  # sólo queda registrado


class DataQualityError(RuntimeError):
    """Algún control de severidad error no pasó; el detalle queda en silver.dq_results."""


@dataclass(frozen=True)
class CheckResult:
    table: str
    rule: str
    severity: str
    failed_rows: int
    total_rows: int
    max_failed_ratio: float = 0.0  # tolerancia: pasa si failed_rows <= total_rows * ratio

    def __post_init__(self):
        if self.severity not in (ERROR, WARN):
            raise ValueError(f"Severidad inválida: {self.severity}")
        if self.failed_rows < 0 or self.total_rows < 0:
            raise ValueError("Los conteos no pueden ser negativos")

    @property
    def failed_ratio(self) -> float:
        return self.failed_rows / self.total_rows if self.total_rows else 0.0

    @property
    def passed(self) -> bool:
        return self.failed_rows <= self.total_rows * self.max_failed_ratio


def blocking_failures(results: Iterable[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.severity == ERROR and not r.passed]


def summarize(results: Iterable[CheckResult]) -> str:
    lines = []
    for r in results:
        status = "OK  " if r.passed else ("FAIL" if r.severity == ERROR else "WARN")
        lines.append(f"[{status}] {r.table}.{r.rule}: {r.failed_rows:,} de {r.total_rows:,} "
                     f"({r.failed_ratio:.3%}, tolerancia {r.max_failed_ratio:.2%})")
    return "\n".join(lines)


def enforce(results: list[CheckResult]) -> None:
    failures = blocking_failures(results)
    if failures:
        raise DataQualityError(
            f"{len(failures)} controles bloqueantes fallaron:\n" + summarize(failures)
        )
