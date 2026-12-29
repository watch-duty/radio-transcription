from __future__ import annotations

import datetime
import unittest
import uuid

import asyncpg

from backend.pipeline.storage import audio_segment_queries
from backend.pipeline.storage.audio_segment_store import AudioSegmentStore
from backend.pipeline.storage.pagination_utils import SortOrder
from backend.pipeline.storage.tests.connection_util import make_mock_pool
from backend.services.audio_segments.models import (
    AnnotationType,
    AudioClassification,
    EvaluationAnnotationData,
    WaveformAnnotationData,
)


class IsUUID:
    def __eq__(self, uuid_val: object) -> bool:
        return isinstance(uuid_val, uuid.UUID)


_SEGMENT_ID = uuid.UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
_FEED_ID = uuid.UUID("bbbbbbbb-cccc-dddd-eeee-ffffffffffff")

_ANNOTATION_ROW = {
    "audio_segment_id": _SEGMENT_ID,
    "type": "TRANSCRIPT",
    "data": {"text": "hello", "errors": []},
    "created_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
    "updated_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
}

_AUDIO_SEGMENT_ROW = {
    "id": _SEGMENT_ID,
    "feed_id": _FEED_ID,
    "classification": "SPEECH",
    "start_timestamp": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
    "end_timestamp": datetime.datetime(2026, 1, 1, 0, 1, tzinfo=datetime.UTC),
    "missing_prior_context": False,
    "missing_post_context": False,
    "source_audio_uris": ["gs://bucket/audio1.ogg"],
    "canonical_audio_uri": "gs://bucket/canonical.ogg",
    "start_audio_offset": datetime.timedelta(seconds=5),
    "end_audio_offset": datetime.timedelta(seconds=10),
    "playback_audio_uri": None,
    "created_at": datetime.datetime(2026, 1, 1, 0, 2, tzinfo=datetime.UTC),
    "annotations": [
        {
            "audio_segment_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            "type": "TRANSCRIPT",
            "data": {"text": "hello", "errors": []},
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
        }
    ],
}


class TestAudioSegmentStore(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.pool = make_mock_pool(
            fetchrow_result=_ANNOTATION_ROW, fetch_result=[_AUDIO_SEGMENT_ROW]
        )
        self.store = AudioSegmentStore(self.pool)

    async def test_add_annotation_success(self) -> None:
        result = await self.store.add_annotation(
            str(_SEGMENT_ID),
            AnnotationType.TRANSCRIPT,
            {"text": "hello", "errors": []},
        )

        self.assertEqual(result.audio_segment_id, str(_SEGMENT_ID))
        self.assertEqual(result.type, "TRANSCRIPT")
        self.assertEqual(
            result.data.model_dump(), {"text": "hello", "errors": []}
        )

    async def test_add_evaluation_annotation_success(self) -> None:
        eval_row = {
            "audio_segment_id": _SEGMENT_ID,
            "type": "EVALUATION",
            "data": {"decisions": ["rule-1"], "errors": []},
            "created_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            "updated_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
        }
        self.pool.fetchrow.return_value = eval_row

        result = await self.store.add_annotation(
            str(_SEGMENT_ID),
            AnnotationType.EVALUATION,
            {"decisions": ["rule-1"], "errors": []},
        )

        self.assertEqual(result.audio_segment_id, str(_SEGMENT_ID))
        self.assertEqual(result.type, "EVALUATION")
        self.assertEqual(
            result.data.model_dump(),
            {"decisions": ["rule-1"], "errors": [], "rule_annotations": {}},
        )

    async def test_add_waveform_annotation_success(self) -> None:
        waveform_data = {
            "peaks": [[0.0, 0.5, 0.25, 1.0]],
            "duration_seconds": 4.0,
        }
        waveform_row = {
            "audio_segment_id": _SEGMENT_ID,
            "type": "WAVEFORM",
            "data": waveform_data,
            "created_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            "updated_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
        }
        self.pool.fetchrow.return_value = waveform_row

        result = await self.store.add_annotation(
            str(_SEGMENT_ID),
            AnnotationType.WAVEFORM,
            waveform_data,
        )

        self.assertEqual(result.type, "WAVEFORM")
        data = result.data
        assert isinstance(data, WaveformAnnotationData)
        self.assertEqual(data.peaks, [[0.0, 0.5, 0.25, 1.0]])
        self.assertEqual(data.duration_seconds, 4.0)

    async def test_add_evaluation_annotation_with_rule_annotations(
        self,
    ) -> None:
        eval_data = {
            "decisions": ["rule-1"],
            "errors": [],
            "rule_annotations": {
                "rule-1": {
                    "text_match": [
                        {"start": 0, "end": 4, "matched_text": "fire"}
                    ]
                }
            },
        }
        eval_row = {
            "audio_segment_id": _SEGMENT_ID,
            "type": "EVALUATION",
            "data": eval_data,
            "created_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            "updated_at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
        }
        self.pool.fetchrow.return_value = eval_row

        result = await self.store.add_annotation(
            str(_SEGMENT_ID),
            AnnotationType.EVALUATION,
            eval_data,
        )

        data = result.data
        assert isinstance(data, EvaluationAnnotationData)
        self.assertIn("rule-1", data.rule_annotations)
        text_match = data.rule_annotations["rule-1"].text_match
        assert text_match is not None
        spans = text_match
        self.assertEqual(len(spans), 1)
        self.assertEqual(spans[0].start, 0)
        self.assertEqual(spans[0].end, 4)
        self.assertEqual(spans[0].matched_text, "fire")

    async def test_add_annotation_invalid_uuid(self) -> None:
        with self.assertRaises(ValueError) as cm:
            await self.store.add_annotation(
                "invalid-uuid", AnnotationType.TRANSCRIPT, {"text": "hello"}
            )
        self.assertIn("Invalid segment_id UUID", str(cm.exception))

    async def test_add_annotation_segment_not_found(self) -> None:
        self.pool.fetchrow.side_effect = (
            asyncpg.exceptions.ForeignKeyViolationError()
        )
        with self.assertRaises(ValueError) as cm:
            await self.store.add_annotation(
                str(_SEGMENT_ID), AnnotationType.TRANSCRIPT, {"text": "hello"}
            )
        self.assertIn("does not exist", str(cm.exception))

    async def test_create_audio_segment_success(self) -> None:
        new_row = _AUDIO_SEGMENT_ROW.copy()
        new_row.pop("annotations", None)
        self.pool.fetchrow.return_value = new_row

        result = await self.store.create_audio_segment(
            segment_id=str(_SEGMENT_ID),
            feed_id=str(_FEED_ID),
            classification=AudioClassification.SPEECH,
            start_timestamp=datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            end_timestamp=datetime.datetime(
                2026, 1, 1, 0, 1, tzinfo=datetime.UTC
            ),
            source_audio_uris=["gs://bucket/audio1.ogg"],
            canonical_audio_uri="gs://bucket/canonical.ogg",
            start_audio_offset=datetime.timedelta(seconds=5),
            end_audio_offset=datetime.timedelta(seconds=10),
            playback_audio_uri=None,
            missing_prior_context=False,
            missing_post_context=False,
        )

        self.assertEqual(result.id, str(_SEGMENT_ID))
        self.assertEqual(result.feed_id, str(_FEED_ID))
        missing_prior_context = False
        missing_post_context = False
        self.pool.fetchrow.assert_called_once_with(
            audio_segment_queries.CREATE_AUDIO_SEGMENT_SQL,
            _SEGMENT_ID,
            _FEED_ID,
            AudioClassification.SPEECH,
            datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC),
            datetime.datetime(2026, 1, 1, 0, 1, tzinfo=datetime.UTC),
            missing_prior_context,
            missing_post_context,
            ["gs://bucket/audio1.ogg"],
            "gs://bucket/canonical.ogg",
            datetime.timedelta(seconds=5),
            datetime.timedelta(seconds=10),
            None,
            None,
        )

    async def test_create_audio_segment_invalid_segment_id(self) -> None:
        with self.assertRaises(ValueError) as cm:
            await self.store.create_audio_segment(
                segment_id="invalid-uuid",
                feed_id=str(_FEED_ID),
                classification=AudioClassification.SPEECH,
                start_timestamp=datetime.datetime(
                    2026, 1, 1, tzinfo=datetime.UTC
                ),
                end_timestamp=datetime.datetime(
                    2026, 1, 1, 0, 1, tzinfo=datetime.UTC
                ),
                source_audio_uris=["gs://bucket/audio1.ogg"],
                missing_prior_context=False,
                missing_post_context=False,
            )
        self.assertIn("Invalid segment_id UUID", str(cm.exception))

    async def test_create_audio_segment_invalid_feed_id(self) -> None:
        with self.assertRaises(ValueError) as cm:
            await self.store.create_audio_segment(
                segment_id=str(_SEGMENT_ID),
                feed_id="invalid-uuid",
                classification=AudioClassification.SPEECH,
                start_timestamp=datetime.datetime(
                    2026, 1, 1, tzinfo=datetime.UTC
                ),
                end_timestamp=datetime.datetime(
                    2026, 1, 1, 0, 1, tzinfo=datetime.UTC
                ),
                source_audio_uris=["gs://bucket/audio1.ogg"],
                missing_prior_context=False,
                missing_post_context=False,
            )
        self.assertIn("Invalid feed_id UUID", str(cm.exception))

    async def test_create_audio_segment_foreign_key_violation(self) -> None:
        self.pool.fetchrow.side_effect = (
            asyncpg.exceptions.ForeignKeyViolationError()
        )
        with self.assertRaises(ValueError) as cm:
            await self.store.create_audio_segment(
                segment_id=str(_SEGMENT_ID),
                feed_id=str(_FEED_ID),
                classification=AudioClassification.SPEECH,
                start_timestamp=datetime.datetime(
                    2026, 1, 1, tzinfo=datetime.UTC
                ),
                end_timestamp=datetime.datetime(
                    2026, 1, 1, 0, 1, tzinfo=datetime.UTC
                ),
                source_audio_uris=["gs://bucket/audio1.ogg"],
                missing_prior_context=False,
                missing_post_context=False,
            )
        self.assertIn("does not exist", str(cm.exception))

    async def test_list_audio_segments(self) -> None:
        result = await self.store.list_audio_segments()

        self.assertEqual(len(result.segments), 1)
        self.assertEqual(result.segments[0].id, str(_SEGMENT_ID))
        self.pool.fetch.assert_called_once_with(
            audio_segment_queries.LIST_AUDIO_SEGMENTS_DESC_SQL,
            None,
            None,
            None,
            None,
            None,
            None,
            101,
            None,
        )

    async def test_list_audio_segments_with_feed_id(self) -> None:
        result = await self.store.list_audio_segments([str(_FEED_ID)])

        self.assertEqual(len(result.segments), 1)
        self.pool.fetch.assert_called_once_with(
            audio_segment_queries.LIST_AUDIO_SEGMENTS_DESC_SQL,
            [_FEED_ID],
            None,
            None,
            None,
            None,
            None,
            101,
            None,
        )

    async def test_list_audio_segments_invalid_feed_id(self) -> None:
        with self.assertRaises(ValueError) as cm:
            await self.store.list_audio_segments(["invalid-uuid"])
        self.assertIn("Invalid feed_id UUID in list", str(cm.exception))

    async def test_list_audio_segments_with_query(self) -> None:
        result = await self.store.list_audio_segments(text_query="search term")

        self.assertEqual(len(result.segments), 1)
        self.pool.fetch.assert_called_once_with(
            audio_segment_queries.LIST_AUDIO_SEGMENTS_DESC_SQL,
            None,
            None,
            None,
            None,
            None,
            None,
            101,
            "search term",
        )

    async def test_list_audio_segments_query_by_alert_filter(self) -> None:
        q = audio_segment_queries
        cases = [
            (None, SortOrder.DESC, q.LIST_AUDIO_SEGMENTS_DESC_SQL),
            (None, SortOrder.ASC, q.LIST_AUDIO_SEGMENTS_ASC_SQL),
            (False, SortOrder.DESC, q.LIST_AUDIO_SEGMENTS_DESC_SQL),
            (False, SortOrder.ASC, q.LIST_AUDIO_SEGMENTS_ASC_SQL),
            (True, SortOrder.DESC, q.LIST_ALERT_AUDIO_SEGMENTS_DESC_SQL),
            (True, SortOrder.ASC, q.LIST_ALERT_AUDIO_SEGMENTS_ASC_SQL),
        ]
        for is_alert, order, expected_sql in cases:
            with self.subTest(is_alert=is_alert, order=order.value):
                self.pool.fetch.reset_mock()
                await self.store.list_audio_segments(
                    [str(_FEED_ID)], order=order, is_alert=is_alert
                )
                self.assertEqual(
                    self.pool.fetch.call_args.args[0], expected_sql
                )


if __name__ == "__main__":
    unittest.main()
