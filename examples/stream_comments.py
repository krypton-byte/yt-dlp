#!/usr/bin/env python3
"""
Example: Streaming YouTube comment extraction with yt-dlp.

Usage:
    python examples/stream_comments.py https://www.youtube.com/watch?v=VIDEO_ID
"""

import json
import sys
import os

# Ensure yt-dlp is importable from this repo
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from yt_dlp import YoutubeDL


# ─────────────────────────────────────────────────────────────────────
# Example 1: Basic streaming — print each comment as it arrives
# ─────────────────────────────────────────────────────────────────────
def example_basic_stream(url):
    """
    Simplest usage: iterate over comments one by one.
    Memory stays constant regardless of total comment count.
    """
    print('\n═══ Example 1: Basic Streaming ═══\n')

    with YoutubeDL({'quiet': True}) as ydl:
        count = 0
        for comment in ydl.extract_comments(url):
            count += 1
            author = comment.get('author', 'Unknown')
            text = comment.get('text', '')[:80]  # truncate for display
            likes = comment.get('like_count', 0)

            print(f'  [{count:>4}] {author}: {text}')
            if likes:
                print(f'         ❤️  {likes} likes')

            # Stop after 20 comments for demo purposes
            if count >= 200:
                print(f'\n  ... stopped after {count} comments (demo limit)')
                break

        print(f'\n  Total comments streamed: {count}')


# ─────────────────────────────────────────────────────────────────────
# Example 2: NDJSON output — pipe-friendly format
# ─────────────────────────────────────────────────────────────────────
def example_ndjson_output(url):
    """
    Output each comment as a JSON line (NDJSON).
    Perfect for piping to other tools:

        python stream_comments.py URL | jq '.text'
        python stream_comments.py URL | kafkacat -P -b broker -t comments
        python stream_comments.py URL > comments.ndjson
    """
    print('\n═══ Example 2: NDJSON Output ═══\n')

    from yt_dlp.extractor.youtube._comments_stream import CommentStreamWriter
    import io

    output = io.StringIO()
    writer = CommentStreamWriter(output_stream=output)

    with YoutubeDL({'quiet': True}) as ydl:
        count = 0
        for comment in ydl.extract_comments(url):
            writer.write_comment(comment)
            count += 1
            if count >= 5:
                break

    writer.finalize()

    # Show the NDJSON output
    for line in output.getvalue().strip().split('\n'):
        parsed = json.loads(line)
        print(f'  {json.dumps(parsed, indent=2, ensure_ascii=False)[:200]}...')
        print()

    print(f'  Written {writer.count} comments as NDJSON')


# ─────────────────────────────────────────────────────────────────────
# Example 3: Filter comments in real-time
# ─────────────────────────────────────────────────────────────────────
def example_filter_comments(url):
    """
    Filter comments as they stream — only keep popular ones.
    No need to download ALL comments first.
    """
    print('\n═══ Example 3: Real-time Filtering (likes > 0) ═══\n')

    with YoutubeDL({'quiet': True}) as ydl:
        popular = []
        total = 0

        for comment in ydl.extract_comments(url):
            total += 1
            likes = comment.get('like_count', 0) or 0

            if likes > 0:
                popular.append({
                    'author': comment.get('author'),
                    'text': comment.get('text', '')[:60],
                    'likes': likes,
                })

            # Stop after scanning 50 comments
            if total >= 50:
                break

        print(f'  Scanned {total} comments, found {len(popular)} with likes > 0:\n')
        for c in sorted(popular, key=lambda x: x['likes'], reverse=True)[:10]:
            print(f'    ❤️ {c["likes"]:>4} | {c["author"]}: {c["text"]}')


# ─────────────────────────────────────────────────────────────────────
# Example 4: Batch processing
# ─────────────────────────────────────────────────────────────────────
def example_batch_processing(url):
    """
    Process comments in batches of N.
    Useful for bulk inserts to databases.
    Memory usage: O(batch_size) instead of O(total_comments).
    """
    print('\n═══ Example 4: Batch Processing ═══\n')

    from yt_dlp.extractor.youtube._comments_stream import iter_comments_batched

    with YoutubeDL({'quiet': True}) as ydl:
        stream = ydl.extract_comments(url)
        batch_num = 0

        for batch in iter_comments_batched(stream, batch_size=10):
            batch_num += 1
            print(f'  Batch {batch_num}: {len(batch)} comments')
            for c in batch:
                print(f'    - {c.get("author", "?"): <20} | {c.get("text", "")[:50]}')

            # Stop after 3 batches for demo
            if batch_num >= 3:
                print(f'\n  ... stopped after {batch_num} batches (demo limit)')
                break


# ─────────────────────────────────────────────────────────────────────
# Example 5: Save to NDJSON file with progress
# ─────────────────────────────────────────────────────────────────────
def example_save_to_file(url, output_path='comments_output.ndjson'):
    """
    Stream comments directly to a .ndjson file with live progress.
    """
    print(f'\n═══ Example 5: Save to {output_path} ═══\n')

    from yt_dlp.extractor.youtube._comments_stream import CommentStreamWriter

    with open(output_path, 'w', encoding='utf-8') as f:
        writer = CommentStreamWriter(output_stream=f)

        with YoutubeDL({'quiet': True}) as ydl:
            for comment in ydl.extract_comments(url):
                writer.write_comment(comment)

                if writer.count % 10 == 0:
                    print(f'\r  Progress: {writer.count} comments saved...', end='', flush=True)

                # Limit for demo
                if writer.count >= 100:
                    break

        writer.finalize()

    print(f'\n  Done! Saved {writer.count} comments to {output_path}')
    print(f'  File size: {os.path.getsize(output_path):,} bytes')


# ─────────────────────────────────────────────────────────────────────
# Example 6: Extract replies only
# ─────────────────────────────────────────────────────────────────────
def example_replies_only(url):
    """
    Stream all comments but only process replies (parent != 'root').
    """
    print('\n═══ Example 6: Replies Only ═══\n')

    with YoutubeDL({'quiet': True}) as ydl:
        total = 0
        replies = 0

        for comment in ydl.extract_comments(url):
            total += 1
            parent = comment.get('parent', 'root')

            if parent != 'root':
                replies += 1
                print(f'  ↪ Reply to {parent}: {comment.get("text", "")[:60]}')

                if replies >= 10:
                    break

            if total >= 200:
                break

        print(f'\n  Found {replies} replies out of {total} comments scanned')


# ─────────────────────────────────────────────────────────────────────
# Example 7: Using info dict directly (alternative approach)
# ─────────────────────────────────────────────────────────────────────
def example_via_info_dict(url):
    """
    Access the comment stream via info dict's __comment_stream__ key.
    This gives you access to both video metadata AND streaming comments.
    """
    print('\n═══ Example 7: Via Info Dict ═══\n')

    opts = {
        'quiet': True,
        'getcomments': True,
        'stream_comments': True,
    }

    with YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)

        if info is None:
            print('  Error: could not extract info')
            return

        # Access video metadata
        print(f'  Video: {info.get("title", "Unknown")}')
        print(f'  Channel: {info.get("uploader", "Unknown")}')
        print(f'  Views: {info.get("view_count", "?")}')
        print()

        # Stream comments from the lazy iterator
        stream = info.get('__comment_stream__')
        if stream is None:
            print('  No comment stream available')
            return

        count = 0
        for comment in stream:
            count += 1
            print(f'  [{count}] {comment.get("author")}: {comment.get("text", "")[:60]}')
            if count >= 10:
                break

        print(f'\n  Streamed {count} comments for "{info.get("title", "?")}"')


# ─────────────────────────────────────────────────────────────────────
# Main — run all examples
# ─────────────────────────────────────────────────────────────────────
if __name__ == '__main__':
    if len(sys.argv) < 2:
        print('Usage: python examples/stream_comments.py <youtube_url> [example_number]')
        print()
        print('Examples:')
        print('  python examples/stream_comments.py https://www.youtube.com/watch?v=VIDEO_ID')
        print('  python examples/stream_comments.py https://www.youtube.com/watch?v=VIDEO_ID 1')
        print('  python examples/stream_comments.py https://www.youtube.com/watch?v=VIDEO_ID 3')
        print()
        print('Available examples:')
        print('  1 - Basic streaming (print each comment)')
        print('  2 - NDJSON output (pipe-friendly format)')
        print('  3 - Real-time filtering (likes > 0)')
        print('  4 - Batch processing (10 per batch)')
        print('  5 - Save to .ndjson file')
        print('  6 - Replies only')
        print('  7 - Via info dict (video metadata + comments)')
        sys.exit(1)

    url = sys.argv[1]
    example_num = int(sys.argv[2]) if len(sys.argv) > 2 else None

    examples = {
        1: example_basic_stream,
        2: example_ndjson_output,
        3: example_filter_comments,
        4: example_batch_processing,
        5: example_save_to_file,
        6: example_replies_only,
        7: example_via_info_dict,
    }

    if example_num:
        fn = examples.get(example_num)
        if fn:
            fn(url)
        else:
            print(f'Unknown example number: {example_num}')
    else:
        # Run example 1 by default
        example_basic_stream(url)
