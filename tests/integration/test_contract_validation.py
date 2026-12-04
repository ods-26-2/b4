from __future__ import annotations

import unittest
import uuid

from tests.integration.contract_validation import validate_message


class P6RecordingsReplyValidationTests(unittest.TestCase):
    def test_accepts_recordings_reply_with_empty_and_populated_results(self):
        message = {
            "message_type": "reply",
            "message_id": str(uuid.uuid4()),
            "schema": "ods.p6.recordings.reply",
            "schema_version": "1.0",
            "producer": "P6",
            "published_at": "2026-12-03T22:00:00.000Z",
            "correlation_id": str(uuid.uuid4()),
            "payload": {
                "status": "OK",
                "recordings": [
                    {
                        "recording_id": "scenario-1",
                        "label": "empty-ended-at",
                        "started_at": "2026-12-03T21:00:00Z",
                        "ended_at": None,
                        "sources": ["camera-1"],
                        "duration_ms": 0,
                    },
                    {
                        "recording_id": "scenario-2",
                        "label": "completed",
                        "started_at": "2026-12-03T20:00:00Z",
                        "ended_at": "2026-12-03T20:01:00Z",
                        "sources": ["camera-1", "microphone-1"],
                        "duration_ms": 60000,
                    },
                ],
            },
        }

        self.assertEqual(
            validate_message(
                message,
                schema="ods.p6.recordings.reply",
                message_type="reply",
                producer="P6",
                payload_fields=("status", "recordings"),
                context_fields=("correlation_id",),
            ),
            [],
        )

    def test_rejects_malformed_recording_metadata(self):
        message = {
            "message_type": "reply",
            "message_id": str(uuid.uuid4()),
            "schema": "ods.p6.recordings.reply",
            "schema_version": "1.0",
            "producer": "P6",
            "published_at": "2026-12-03T22:00:00Z",
            "correlation_id": str(uuid.uuid4()),
            "payload": {
                "status": "OK",
                "recordings": [
                    {
                        "recording_id": "scenario-1",
                        "label": "invalid",
                        "started_at": "not-a-timestamp",
                        "ended_at": "2026-12-03T20:01:00-03:00",
                        "sources": [1],
                        "duration_ms": True,
                    },
                    {
                        "recording_id": "scenario-2",
                        "label": "missing-ended-at",
                        "started_at": "2026-12-03T20:00:00Z",
                        "sources": [],
                        "duration_ms": 0,
                    }
                ],
            },
        }

        errors = validate_message(
            message,
            schema="ods.p6.recordings.reply",
            message_type="reply",
            producer="P6",
            payload_fields=("status", "recordings"),
            context_fields=("correlation_id",),
        )

        self.assertIn("recordings[0].started_at must be an ISO 8601 timestamp", errors)
        self.assertIn(
            "recordings[0].ended_at must be an ISO 8601 timestamp or null",
            errors,
        )
        self.assertIn("recordings[1].ended_at is required", errors)
        self.assertIn("recordings[0].sources must be an array of strings", errors)
        self.assertIn(
            "recordings[0].duration_ms must be a non-negative integer",
            errors,
        )
