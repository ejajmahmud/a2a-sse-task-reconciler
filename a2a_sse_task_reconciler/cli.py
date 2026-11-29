"""CLI for A2A SSE Task Reconciler."""
import argparse
import json
from typing import List, Optional
from .core import A2ATaskStreamReconciler, StreamReconcileError


_DEMO_SSE = """id: 1
data: {"result":{"kind":"status-update","taskId":"demo-1","status":{"state":"working"}}}

id: 2
data: {"result":{"kind":"artifact-update","taskId":"demo-1","artifact":{"artifactId":"ans","parts":[{"kind":"text","text":"Part A "}]},"append":false,"lastChunk":false}}

id: 3
data: {"result":{"kind":"artifact-update","taskId":"demo-1","artifact":{"artifactId":"ans","parts":[{"kind":"text","text":"Part B"}]},"append":true,"lastChunk":true}}

id: 4
data: {"result":{"kind":"status-update","taskId":"demo-1","status":{"state":"completed"},"final":true}}
"""


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Reconcile A2A SSE task status and artifact streams")
    parser.add_argument("--task-id", default="demo-1", help="Expected A2A taskId")
    parser.add_argument("--input", help="Path to raw SSE stream file")
    parser.add_argument("--strict-gaps", action="store_true", help="Fail on sequence gaps")
    args = parser.parse_args(argv)

    raw = _DEMO_SSE
    if args.input:
        with open(args.input, "r", encoding="utf-8") as fh:
            raw = fh.read()

    reconciler = A2ATaskStreamReconciler(args.task_id, strict_gaps=args.strict_gaps)
    try:
        snap = reconciler.ingest_sse(raw)
        print(json.dumps({
            "taskId": snap.task_id,
            "state": snap.state,
            "isTerminal": snap.is_terminal,
            "artifacts": {k: v["text"] for k, v in snap.artifacts.items()},
            "gaps": snap.sequence_gaps,
        }, indent=2))
        return 0
    except StreamReconcileError as exc:
        print(json.dumps({"error": str(exc)}, indent=2))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
