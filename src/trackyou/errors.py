"""Custom exception hierarchy for Trackyou."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from trackyou.models import StepRecord


class TrackyouError(RuntimeError):
    """Base exception for all Trackyou errors."""


class ManifestError(TrackyouError):
    """Base exception for manifest loading or validation failures."""


class SchemaVersionError(ManifestError):
    """Raised when a manifest file has an unsupported ``schema_version``."""


class ManifestMismatchError(ManifestError):
    """Raised when an existing manifest's ``name`` does not match the requested tracker."""


class ManifestCorruptError(ManifestError):
    """Raised when an existing manifest file cannot be parsed or lacks required fields."""


class ManifestNotReadyError(ManifestError):
    """Raised when loading an upstream manifest with ``require_ready=True`` that is not complete."""


class LockContentionError(TrackyouError):
    """Raised when another process already holds the exclusive lock for a manifest."""


class DependencyError(TrackyouError):
    """Raised when a step declares a missing or non-completed ``depends_on`` upstream step."""


class OutputValidationError(TrackyouError):
    """Raised when declared step outputs are missing, empty, or invalid after execution."""


class InputMutationError(TrackyouError):
    """Raised when an input file is modified while a step is executing."""


class CommandExecutionError(TrackyouError):
    """Raised when a command launched via ``Tracker.run_command`` fails."""

    def __init__(self, message: str, *, record: StepRecord | None = None) -> None:
        super().__init__(message)
        self.record = record
