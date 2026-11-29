"""A2A SSE Task Reconciler: SSE stream parsing, sequence-gap detection, and artifact assembly."""
from .core import (
    A2ATaskStreamReconciler,
    ReconciledTask,
    SseFrame,
    StreamReconcileError,
    TERMINAL_STATES,
    parse_sse_events,
)
__version__ = "0.1.0"
