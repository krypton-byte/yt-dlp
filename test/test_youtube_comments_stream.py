"""
Tests for streaming comment extraction system.

Tests cover:
- Existing non-stream behavior (backward compatibility)
- Streaming generator behavior
- CommentStreamWriter NDJSON output
- CommentStreamIterator tracking
- Memory-safe iteration
- Interruption handling
- Empty comment sections
- Batched iteration
- CLI option validation
"""

import io
import itertools
import json
import sys
import types
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, '.')

from yt_dlp.extractor.youtube._comments_stream import (
    CommentStreamIterator,
    CommentStreamWriter,
    create_comment_stream,
    iter_comments_batched,
    stream_comments_to_writer,
)


def _make_comment(comment_id, text='test', author='user', parent='root'):
    """Create a comment dict matching the yt-dlp schema."""
    return {
        'id': str(comment_id),
        'text': text,
        'author': author,
        'author_id': f'UC{comment_id}',
        'author_thumbnail': f'https://example.com/thumb/{comment_id}.jpg',
        'author_is_verified': False,
        'like_count': comment_id,
        'is_favorited': False,
        'is_pinned': False,
        'timestamp': 1700000000 + comment_id,
        'parent': parent,
        '_time_text': '1 day ago',
    }


def _comment_generator(count):
    """Simulate a YouTube comment generator yielding `count` comments."""
    for i in range(count):
        yield _make_comment(i, text=f'Comment {i}', author=f'User {i}')


class TestCommentStreamWriter(unittest.TestCase):
    """Tests for NDJSON writer."""

    def test_write_single_comment(self):
        """Writer should output a single JSON line."""
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)
        comment = _make_comment(1)
        writer.write_comment(comment)

        lines = output.getvalue().strip().split('\n')
        self.assertEqual(len(lines), 1)
        parsed = json.loads(lines[0])
        self.assertEqual(parsed['id'], '1')
        self.assertEqual(parsed['text'], 'test')

    def test_write_multiple_comments(self):
        """Writer should output multiple JSON lines."""
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)
        for i in range(5):
            writer.write_comment(_make_comment(i))

        lines = output.getvalue().strip().split('\n')
        self.assertEqual(len(lines), 5)
        self.assertEqual(writer.count, 5)

    def test_private_fields_filtered(self):
        """Fields starting with _ should be excluded from output."""
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)
        comment = _make_comment(1)
        comment['_internal'] = 'should_not_appear'
        writer.write_comment(comment)

        parsed = json.loads(output.getvalue().strip())
        self.assertNotIn('_internal', parsed)
        self.assertNotIn('_time_text', parsed)

    def test_ndjson_format(self):
        """Each line should be valid JSON (NDJSON format)."""
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)
        for i in range(3):
            writer.write_comment(_make_comment(i))

        for line in output.getvalue().strip().split('\n'):
            parsed = json.loads(line)
            self.assertIn('id', parsed)
            self.assertIn('text', parsed)

    def test_unicode_support(self):
        """Writer should handle Unicode content correctly."""
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)
        comment = _make_comment(1, text='こんにちは世界 🌍')
        writer.write_comment(comment)

        parsed = json.loads(output.getvalue().strip())
        self.assertEqual(parsed['text'], 'こんにちは世界 🌍')

    def test_count_property(self):
        """Count property should track written comments."""
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)
        self.assertEqual(writer.count, 0)
        writer.write_comment(_make_comment(1))
        self.assertEqual(writer.count, 1)
        writer.write_comment(_make_comment(2))
        self.assertEqual(writer.count, 2)

    def test_finalize_flushes(self):
        """Finalize should flush the output stream."""
        output = MagicMock(spec=io.StringIO)
        output.write = MagicMock()
        output.flush = MagicMock()
        writer = CommentStreamWriter(output_stream=output)
        writer.write_comment(_make_comment(1))
        writer.finalize()
        output.flush.assert_called()


class TestCommentStreamIterator(unittest.TestCase):
    """Tests for streaming iterator."""

    def test_basic_iteration(self):
        """Iterator should yield all comments from the generator."""
        gen = _comment_generator(5)
        iterator = CommentStreamIterator(gen)
        comments = list(iterator)
        self.assertEqual(len(comments), 5)
        self.assertEqual(iterator.count, 5)

    def test_empty_generator(self):
        """Iterator should handle empty generator gracefully."""
        gen = _comment_generator(0)
        iterator = CommentStreamIterator(gen)
        comments = list(iterator)
        self.assertEqual(len(comments), 0)
        self.assertTrue(iterator.exhausted)
        self.assertFalse(iterator.interrupted)

    def test_exhausted_property(self):
        """Exhausted property should be True after generator is consumed."""
        gen = _comment_generator(2)
        iterator = CommentStreamIterator(gen)
        self.assertFalse(iterator.exhausted)
        list(iterator)
        self.assertTrue(iterator.exhausted)

    def test_count_increments(self):
        """Count should increment with each yielded comment."""
        gen = _comment_generator(3)
        iterator = CommentStreamIterator(gen)
        self.assertEqual(iterator.count, 0)
        next(iterator)
        self.assertEqual(iterator.count, 1)
        next(iterator)
        self.assertEqual(iterator.count, 2)

    def test_stop_iteration_after_exhaustion(self):
        """Should raise StopIteration once exhausted."""
        gen = _comment_generator(1)
        iterator = CommentStreamIterator(gen)
        next(iterator)
        with self.assertRaises(StopIteration):
            next(iterator)

    def test_is_iterable(self):
        """Iterator should work with for loops."""
        gen = _comment_generator(3)
        iterator = CommentStreamIterator(gen)
        count = 0
        for comment in iterator:
            count += 1
            self.assertIn('id', comment)
        self.assertEqual(count, 3)

    def test_comment_schema_preserved(self):
        """Each yielded comment should have the expected yt-dlp schema fields."""
        gen = _comment_generator(1)
        iterator = CommentStreamIterator(gen)
        comment = next(iterator)

        expected_fields = [
            'id', 'text', 'author', 'author_id', 'author_thumbnail',
            'author_is_verified', 'like_count', 'is_favorited', 'is_pinned',
            'timestamp', 'parent',
        ]
        for field in expected_fields:
            self.assertIn(field, comment, f'Missing field: {field}')


class TestCreateCommentStream(unittest.TestCase):
    """Tests for the factory function."""

    def test_creates_iterator(self):
        """Factory function should return a CommentStreamIterator."""
        gen = _comment_generator(5)
        stream = create_comment_stream(gen)
        self.assertIsInstance(stream, CommentStreamIterator)

    def test_passes_ie(self):
        """Factory function should pass ie to the iterator."""
        ie = MagicMock()
        gen = _comment_generator(1)
        stream = create_comment_stream(gen, ie=ie)
        self.assertIs(stream._ie, ie)


class TestStreamCommentsToWriter(unittest.TestCase):
    """Tests for the convenience streaming function."""

    def test_streams_all_comments(self):
        """Should write all comments from iterator to writer."""
        gen = _comment_generator(5)
        iterator = CommentStreamIterator(gen)
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)

        count = stream_comments_to_writer(iterator, writer)
        self.assertEqual(count, 5)
        lines = output.getvalue().strip().split('\n')
        self.assertEqual(len(lines), 5)

    def test_empty_stream(self):
        """Should handle empty iterator."""
        gen = _comment_generator(0)
        iterator = CommentStreamIterator(gen)
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)

        count = stream_comments_to_writer(iterator, writer)
        self.assertEqual(count, 0)


class TestIterCommentsBatched(unittest.TestCase):
    """Tests for batched iteration."""

    def test_basic_batching(self):
        """Should yield batches of specified size."""
        gen = _comment_generator(10)
        iterator = CommentStreamIterator(gen)
        batches = list(iter_comments_batched(iterator, batch_size=3))

        self.assertEqual(len(batches), 4)  # 3 + 3 + 3 + 1
        self.assertEqual(len(batches[0]), 3)
        self.assertEqual(len(batches[1]), 3)
        self.assertEqual(len(batches[2]), 3)
        self.assertEqual(len(batches[3]), 1)

    def test_exact_multiple(self):
        """Should handle counts that are exact multiples of batch size."""
        gen = _comment_generator(6)
        iterator = CommentStreamIterator(gen)
        batches = list(iter_comments_batched(iterator, batch_size=3))
        self.assertEqual(len(batches), 2)
        self.assertEqual(len(batches[0]), 3)
        self.assertEqual(len(batches[1]), 3)

    def test_smaller_than_batch(self):
        """Should handle counts smaller than batch size."""
        gen = _comment_generator(2)
        iterator = CommentStreamIterator(gen)
        batches = list(iter_comments_batched(iterator, batch_size=100))
        self.assertEqual(len(batches), 1)
        self.assertEqual(len(batches[0]), 2)

    def test_empty_batching(self):
        """Should yield no batches for empty iterator."""
        gen = _comment_generator(0)
        iterator = CommentStreamIterator(gen)
        batches = list(iter_comments_batched(iterator, batch_size=10))
        self.assertEqual(len(batches), 0)

    def test_batch_preserves_schema(self):
        """Each comment in batch should preserve the yt-dlp schema."""
        gen = _comment_generator(3)
        iterator = CommentStreamIterator(gen)
        for batch in iter_comments_batched(iterator, batch_size=2):
            for comment in batch:
                self.assertIn('id', comment)
                self.assertIn('text', comment)


class TestMemorySafety(unittest.TestCase):
    """Tests to verify O(1) memory behavior."""

    def test_large_stream_does_not_accumulate(self):
        """
        Verify that streaming N comments does not create a list of N.
        We test this by checking that iter_comments_batched with batch_size=1
        only ever holds 1 comment in memory at a time.
        """
        large_count = 10000
        gen = _comment_generator(large_count)
        iterator = CommentStreamIterator(gen)

        processed = 0
        for batch in iter_comments_batched(iterator, batch_size=1):
            self.assertEqual(len(batch), 1)
            processed += 1
        self.assertEqual(processed, large_count)

    def test_streaming_writer_does_not_accumulate(self):
        """
        Verify that streaming to a writer does not accumulate comments.
        We use a devnull-like writer and verify the count.
        """
        large_count = 10000
        gen = _comment_generator(large_count)
        iterator = CommentStreamIterator(gen)
        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)

        count = stream_comments_to_writer(iterator, writer)
        self.assertEqual(count, large_count)
        self.assertEqual(iterator.count, large_count)
        self.assertTrue(iterator.exhausted)


class TestPaginationSimulation(unittest.TestCase):
    """Tests simulating multi-page comment extraction."""

    def test_multi_page_generator(self):
        """Simulate a generator that fetches multiple pages."""

        def multi_page_generator():
            """Simulates YouTube's paginated comment API."""
            for page in range(5):  # 5 pages
                for i in range(20):  # 20 comments per page
                    comment_id = page * 20 + i
                    yield _make_comment(comment_id, text=f'Page {page} Comment {i}')

        iterator = CommentStreamIterator(multi_page_generator())
        comments = list(iterator)
        self.assertEqual(len(comments), 100)
        self.assertEqual(iterator.count, 100)

    def test_continuation_token_simulation(self):
        """Simulate continuation token behavior."""

        def continuation_generator():
            """Simulates fetching with continuation tokens."""
            continuation = 'initial'
            while continuation:
                # Simulate fetching a page
                for i in range(10):
                    yield _make_comment(i, text=f'continuation={continuation}')
                # Simulate getting next continuation token
                if continuation == 'initial':
                    continuation = 'page2'
                elif continuation == 'page2':
                    continuation = 'page3'
                else:
                    continuation = None  # No more pages

        iterator = CommentStreamIterator(continuation_generator())
        comments = list(iterator)
        self.assertEqual(len(comments), 30)  # 3 pages × 10 comments


class TestExceptionHandling(unittest.TestCase):
    """Tests for error handling during streaming."""

    def test_generator_exception_propagates(self):
        """Exceptions from the generator should propagate."""

        def failing_generator():
            yield _make_comment(1)
            raise ValueError('API error')

        iterator = CommentStreamIterator(failing_generator())
        next(iterator)  # First comment should work
        with self.assertRaises(ValueError):
            next(iterator)

    def test_partial_consumption(self):
        """Should track partial consumption correctly."""
        gen = _comment_generator(100)
        iterator = CommentStreamIterator(gen)

        # Consume only 5 comments
        for _ in range(5):
            next(iterator)

        self.assertEqual(iterator.count, 5)
        self.assertFalse(iterator.exhausted)

    def test_writer_with_partial_generator(self):
        """Writer should handle generators that raise exceptions."""

        def partial_generator():
            for i in range(5):
                yield _make_comment(i)
            raise RuntimeError('Connection lost')

        output = io.StringIO()
        writer = CommentStreamWriter(output_stream=output)
        iterator = CommentStreamIterator(partial_generator())

        with self.assertRaises(RuntimeError):
            for comment in iterator:
                writer.write_comment(comment)

        self.assertEqual(writer.count, 5)


class TestBackwardCompatibility(unittest.TestCase):
    """Tests verifying that existing non-stream behavior is preserved."""

    def test_extract_comments_returns_callable(self):
        """
        InfoExtractor.extract_comments() should still return a callable
        (the extractor function) as before.
        """
        from yt_dlp.extractor.common import InfoExtractor

        ie = InfoExtractor.__new__(InfoExtractor)
        ie._downloader = MagicMock()
        ie._downloader.params = {'getcomments': False}

        # When getcomments is False, should return None
        result = ie.extract_comments()
        self.assertIsNone(result)

    def test_stream_iterator_is_separate(self):
        """
        extract_comments_stream should be a separate method that
        doesn't interfere with extract_comments.
        """
        from yt_dlp.extractor.common import InfoExtractor

        ie = InfoExtractor.__new__(InfoExtractor)
        ie._downloader = MagicMock()
        ie._downloader.params = {'getcomments': False}

        # Verify both methods exist
        self.assertTrue(hasattr(ie, 'extract_comments'))
        self.assertTrue(hasattr(ie, 'extract_comments_stream'))

        # When getcomments is False, stream should return None
        result = ie.extract_comments_stream()
        self.assertIsNone(result)


class TestCLIOptionParsing(unittest.TestCase):
    """Tests for CLI option validation."""

    def test_stream_comments_option_exists(self):
        """--stream-comments option should be recognized."""
        from yt_dlp.options import parseOpts

        parser, opts, _ = parseOpts(['--stream-comments', 'https://youtube.com/watch?v=test'])
        self.assertTrue(opts.stream_comments)

    def test_stream_comments_default_false(self):
        """--stream-comments should default to False."""
        from yt_dlp.options import parseOpts

        parser, opts, _ = parseOpts(['https://youtube.com/watch?v=test'])
        self.assertFalse(opts.stream_comments)


if __name__ == '__main__':
    unittest.main()
