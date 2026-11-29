"""Core reconciler for A2A TaskStatusUpdateEvent and TaskArtifactUpdateEvent SSE streams."""
import json
from dataclasses import dataclass, field
from typing import Any, Dict, FrozenSet, List, Optional, Set, Tuple


TERMINAL_STATES: FrozenSet[str] = frozenset({"completed", "failed", "canceled", "rejected"})
VALID_STATES: FrozenSet[str] = frozenset(
    {"submitted", "working", "input-required", "auth-required"} | TERMINAL_STATES
)


class StreamReconcileError(ValueError):
    """Raised when an A2A SSE stream violates task identity or terminal-state invariants."""


@dataclass
class SseFrame:
    event_id: Optional[str]
    event_type: str
    data: str


@dataclass
class ReconciledTask:
    task_id: str
    state: str
    is_terminal: bool
    status_history: List[str] = field(default_factory=list)
    artifacts: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    sequence_gaps: List[Tuple[int, int]] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    last_seq: Optional[int] = None


def parse_sse_events(raw_stream: str) -> List[SseFrame]:
    frames: List[SseFrame] = []
    event_id: Optional[str] = None
    event_type = "message"
    data_lines: List[str] = []

    def _flush() -> None:
        nonlocal event_id, event_type, data_lines
        if data_lines or event_id is not None:
            frames.append(SseFrame(event_id=event_id, event_type=event_type, data="\n".join(data_lines)))
        event_id = None
        event_type = "message"
        data_lines = []

    for line in raw_stream.splitlines():
        if line == "":
            _flush()
            continue
        if line.startswith(":"):
            continue
        if ":" in line:
            field_name, rest = line.split(":", 1)
            val = rest[1:] if rest.startswith(" ") else rest
        else:
            field_name, val = line, ""

        if field_name == "id":
            event_id = val
        elif field_name == "event":
            event_type = val
        elif field_name == "data":
            data_lines.append(val)

    _flush()
    return frames


class A2ATaskStreamReconciler:
    """Reconciles A2A status and chunked artifact SSE events into a consistent task snapshot."""

    def __init__(self, task_id: str, strict_gaps: bool = False):
        if not task_id:
            raise StreamReconcileError("task_id must be non-empty")
        self.task_id = task_id
        self.strict_gaps = strict_gaps
        self._state = "submitted"
        self._status_history: List[str] = []
        self._artifacts: Dict[str, Dict[str, Any]] = {}
        self._seen_seqs: Set[int] = set()
        self._last_seq: Optional[int] = None
        self._gaps: List[Tuple[int, int]] = []
        self._warnings: List[str] = []

    def _check_sequence(self, seq: Optional[int]) -> bool:
        """Returns False if duplicate sequence should be skipped."""
        if seq is None:
            return True
        if seq in self._seen_seqs:
            self._warnings.append(f"Duplicate sequence {seq} ignored")
            return False
        if self._last_seq is not None:
            if seq > self._last_seq + 1:
                gap = (self._last_seq + 1, seq - 1)
                self._gaps.append(gap)
                if self.strict_gaps:
                    raise StreamReconcileError(f"Sequence gap detected: missing {gap[0]}..{gap[1]}")
                self._warnings.append(f"Sequence gap {gap[0]}..{gap[1]}")
            elif seq < self._last_seq:
                self._warnings.append(f"Out-of-order sequence {seq} after {self._last_seq}")
        self._seen_seqs.add(seq)
        if self._last_seq is None or seq > self._last_seq:
            self._last_seq = seq
        return True

    def _apply_status(self, payload: Dict[str, Any]) -> None:
        status = payload.get("status")
        if not isinstance(status, dict):
            raise StreamReconcileError("TaskStatusUpdateEvent missing status object")
        new_state = status.get("state")
        if new_state not in VALID_STATES:
            raise StreamReconcileError(f"Unknown A2A task state: {new_state!r}")

        if self._state in TERMINAL_STATES:
            if new_state != self._state:
                raise StreamReconcileError(
                    f"Illegal transition from terminal state {self._state!r} to {new_state!r}"
                )
            self._warnings.append(f"Redundant terminal status {new_state!r} ignored")
            return

        self._state = new_state
        self._status_history.append(new_state)

    def _apply_artifact(self, payload: Dict[str, Any]) -> None:
        if self._state in TERMINAL_STATES:
            raise StreamReconcileError(f"Cannot append artifact after terminal state {self._state!r}")
        art = payload.get("artifact")
        if not isinstance(art, dict) or not art.get("artifactId"):
            raise StreamReconcileError("TaskArtifactUpdateEvent missing artifact.artifactId")
        art_id = str(art["artifactId"])
        append = bool(payload.get("append", False))
        last_chunk = bool(payload.get("lastChunk", True))

        parts = art.get("parts") or []
        if not isinstance(parts, list):
            raise StreamReconcileError("artifact.parts must be a list")

        text_chunk = "".join(
            str(p.get("text", "")) for p in parts if isinstance(p, dict) and p.get("kind", "text") == "text"
        )

        if not append or art_id not in self._artifacts:
            self._artifacts[art_id] = {
                "artifactId": art_id,
                "name": art.get("name"),
                "parts": list(parts),
                "text": text_chunk,
                "complete": last_chunk,
            }
        else:
            entry = self._artifacts[art_id]
            if entry["complete"]:
                raise StreamReconcileError(f"Artifact {art_id!r} already finalized by lastChunk=True")
            entry["parts"].extend(parts)
            entry["text"] += text_chunk
            entry["complete"] = last_chunk

    def apply_event(self, event: Dict[str, Any], seq: Optional[int] = None) -> None:
        payload = event.get("result", event) if isinstance(event, dict) else None
        if not isinstance(payload, dict):
            raise StreamReconcileError("SSE event payload must be a JSON object")
        ev_task_id = payload.get("taskId")
        if ev_task_id and ev_task_id != self.task_id:
            raise StreamReconcileError(f"Event taskId {ev_task_id!r} does not match {self.task_id!r}")

        effective_seq = payload.get("seq", seq)
        if effective_seq is not None:
            effective_seq = int(effective_seq)
        if not self._check_sequence(effective_seq):
            return

        kind = payload.get("kind")
        if kind == "status-update" or ("status" in payload and kind != "artifact-update"):
            self._apply_status(payload)
        elif kind == "artifact-update" or "artifact" in payload:
            self._apply_artifact(payload)
        else:
            raise StreamReconcileError(f"Unrecognized A2A stream event kind: {kind!r}")

    def ingest_sse(self, raw_stream: str) -> ReconciledTask:
        for frame in parse_sse_events(raw_stream):
            if not frame.data.strip() or frame.data.strip() == "[DONE]":
                continue
            seq: Optional[int] = None
            if frame.event_id is not None and frame.event_id.isdigit():
                seq = int(frame.event_id)
            try:
                parsed = json.loads(frame.data)
            except json.JSONDecodeError as exc:
                raise StreamReconcileError(f"Malformed JSON in SSE frame: {exc}")
            self.apply_event(parsed, seq=seq)
        return self.snapshot()

    def snapshot(self) -> ReconciledTask:
        return ReconciledTask(
            task_id=self.task_id,
            state=self._state,
            is_terminal=self._state in TERMINAL_STATES,
            status_history=list(self._status_history),
            artifacts={k: dict(v) for k, v in self._artifacts.items()},
            sequence_gaps=list(self._gaps),
            warnings=list(self._warnings),
            last_seq=self._last_seq,
        )
