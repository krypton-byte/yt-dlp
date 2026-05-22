"""
Streaming comment extraction support for YouTube.

This module provides generator-based comment extraction that yields
comments incrementally, enabling O(1) memory consumption for
arbitrarily large comment sections.

Usage:
    # Via Python API
    for comment in ydl.extract_comments(url):
        process(comment)

    # Via CLI
    yt-dlp --stream-comments URL

Architecture:
    YouTube API page → Parse page → Yield comments immediately →
    Fetch next continuation token → Repeat

This module is designed to be maintained as an external patch with
minimal footprint on the existing codebase.
"""

import itertools
import json
import sys


class CommentStreamWriter:
    """
    Writes comments to an output stream in NDJSON format.

    Designed for pipeline integration with systems like:
    - Kafka, Redis, RabbitMQ
    - ClickHouse, PostgreSQL COPY
    - Log processors, analytics pipelines
    """

    def __init__(self, output_stream=None, flush_every=1):
        """
        Args:
            output_stream: File-like object to write to (default: sys.stdout)
            flush_every: Flush after this many comments (default: 1 for real-time)
        """
        self._stream = output_stream or sys.stdout
        self._flush_every = flush_every
        self._count = 0

    def write_comment(self, comment):
        """Write a single comment as NDJSON line."""
        # Filter out internal/private fields (prefixed with _)
        clean = {k: v for k, v in comment.items() if not k.startswith('_')}
        line = json.dumps(clean, ensure_ascii=False, separators=(',', ':'))
        self._stream.write(line + '\n')
        self._count += 1
        if self._count % self._flush_every == 0:
            self._stream.flush()

    def finalize(self):
        """Flush any remaining buffered output."""
        self._stream.flush()

    @property
    def count(self):
        return self._count


class CommentStreamIterator:
    """
    Wraps a comment generator to provide an iterator interface with
    tracking metadata and safe interruption handling.

    This is the primary interface for streaming comment consumption.
    It avoids accumulating comments in memory - each comment is
    yielded and then discarded.
    """

    def __init__(self, generator, ie=None):
        """
        Args:
            generator: The underlying comment generator from _comment_entries
            ie: InfoExtractor instance for logging
        """
        self._generator = generator
        self._ie = ie
        self._count = 0
        self._interrupted = False
        self._exhausted = False

    def __iter__(self):
        return self

    def __next__(self):
        if self._exhausted or self._interrupted:
            raise StopIteration

        try:
            comment = next(self._generator)
            self._count += 1
            return comment
        except StopIteration:
            self._exhausted = True
            raise
        except KeyboardInterrupt:
            self._interrupted = True
            if self._ie:
                self._ie.to_screen('Interrupted by user')
            raise StopIteration

    @property
    def count(self):
        """Number of comments yielded so far."""
        return self._count

    @property
    def interrupted(self):
        """Whether iteration was interrupted by the user."""
        return self._interrupted

    @property
    def exhausted(self):
        """Whether the generator has been fully consumed."""
        return self._exhausted


def create_comment_stream(comment_generator, ie=None):
    """
    Factory function to create a CommentStreamIterator from
    a raw comment generator.

    This is the recommended entry point for streaming comment
    extraction.

    Args:
        comment_generator: Generator yielding comment dicts
        ie: InfoExtractor instance for logging

    Returns:
        CommentStreamIterator that yields comments one at a time
    """
    return CommentStreamIterator(comment_generator, ie=ie)


def stream_comments_to_writer(comment_iterator, writer):
    """
    Consume a comment iterator and write each comment to a writer.

    This is a convenience function for CLI streaming mode.

    Args:
        comment_iterator: Iterator yielding comment dicts
        writer: CommentStreamWriter instance

    Returns:
        Number of comments written
    """
    try:
        for comment in comment_iterator:
            writer.write_comment(comment)
    except KeyboardInterrupt:
        pass
    finally:
        writer.finalize()
    return writer.count


def iter_comments_batched(comment_iterator, batch_size=100):
    """
    Yield comments in batches for scenarios where batch processing
    is preferred over individual comment processing.

    Memory usage is O(batch_size) instead of O(total_comments).

    Args:
        comment_iterator: Iterator yielding comment dicts
        batch_size: Number of comments per batch

    Yields:
        Lists of comment dicts, each of length <= batch_size
    """
    iterator = iter(comment_iterator)
    while True:
        batch = list(itertools.islice(iterator, batch_size))
        if not batch:
            break
        yield batch
