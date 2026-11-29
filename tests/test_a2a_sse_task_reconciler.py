import contextlib
import io
import json
import unittest
from a2a_sse_task_reconciler import (
    A2ATaskStreamReconciler,
    StreamReconcileError,
    parse_sse_events,
)
from a2a_sse_task_reconciler.cli import main


class TestA2ASseTaskReconciler(unittest.TestCase):
    def test_parses_and_assembles_chunked_artifacts(self):
        raw = (
            'id: 1\ndata: {"result":{"kind":"status-update","taskId":"t1","status":{"state":"working"}}}\n\n'
            'id: 2\ndata: {"result":{"kind":"artifact-update","taskId":"t1","artifact":{"artifactId":"doc","parts":[{"kind":"text","text":"alpha "}]},"append":false,"lastChunk":false}}\n\n'
            'id: 3\ndata: {"result":{"kind":"artifact-update","taskId":"t1","artifact":{"artifactId":"doc","parts":[{"kind":"text","text":"beta"}]},"append":true,"lastChunk":true}}\n\n'
            'id: 4\ndata: {"result":{"kind":"status-update","taskId":"t1","status":{"state":"completed"}}}\n\n'
        )
        frames = parse_sse_events(raw)
        self.assertEqual(len(frames), 4)
        snap = A2ATaskStreamReconciler("t1").ingest_sse(raw)
        self.assertEqual(snap.state, "completed")
        self.assertTrue(snap.is_terminal)
        self.assertEqual(snap.artifacts["doc"]["text"], "alpha beta")
        self.assertTrue(snap.artifacts["doc"]["complete"])

    def test_detects_sequence_gaps_and_ignores_duplicates(self):
        rec = A2ATaskStreamReconciler("t1", strict_gaps=False)
        rec.apply_event({"kind": "status-update", "taskId": "t1", "status": {"state": "working"}}, seq=1)
        rec.apply_event({"kind": "status-update", "taskId": "t1", "status": {"state": "working"}}, seq=1)
        rec.apply_event({"kind": "status-update", "taskId": "t1", "status": {"state": "completed"}}, seq=4)
        snap = rec.snapshot()
        self.assertEqual(snap.sequence_gaps, [(2, 3)])
        self.assertIn("Duplicate sequence 1 ignored", snap.warnings)

        strict = A2ATaskStreamReconciler("t1", strict_gaps=True)
        strict.apply_event({"kind": "status-update", "taskId": "t1", "status": {"state": "working"}}, seq=1)
        with self.assertRaises(StreamReconcileError):
            strict.apply_event({"kind": "status-update", "taskId": "t1", "status": {"state": "completed"}}, seq=3)

    def test_terminal_state_guard_blocks_revert_or_late_artifact(self):
        rec = A2ATaskStreamReconciler("t1")
        rec.apply_event({"kind": "status-update", "taskId": "t1", "status": {"state": "completed"}}, seq=1)
        with self.assertRaises(StreamReconcileError):
            rec.apply_event({"kind": "status-update", "taskId": "t1", "status": {"state": "working"}}, seq=2)
        with self.assertRaises(StreamReconcileError):
            rec.apply_event({"kind": "artifact-update", "taskId": "t1", "artifact": {"artifactId": "a", "parts": []}}, seq=3)

    def test_rejects_mismatched_task_id_and_post_final_chunk(self):
        rec = A2ATaskStreamReconciler("t1")
        with self.assertRaises(StreamReconcileError):
            rec.apply_event({"kind": "status-update", "taskId": "other", "status": {"state": "working"}})
        rec.apply_event({"kind": "artifact-update", "taskId": "t1", "artifact": {"artifactId": "a1", "parts": [{"kind": "text", "text": "x"}]}, "lastChunk": True})
        with self.assertRaises(StreamReconcileError):
            rec.apply_event({"kind": "artifact-update", "taskId": "t1", "artifact": {"artifactId": "a1", "parts": [{"kind": "text", "text": "y"}]}, "append": True, "lastChunk": True})

    def test_cli_main_demo(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["state"], "completed")
        self.assertEqual(data["artifacts"]["ans"], "Part A Part B")


if __name__ == "__main__":
    unittest.main()
