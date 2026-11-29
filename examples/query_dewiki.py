#!/usr/bin/env python3
"""First query against the Wikipedia SQLite database.

Downloads the prebuilt database from Hugging Face once (~4.8 GB) and runs a
full-text search against it. Use --db to point at a file you already have:

    python examples/query_dewiki.py "Berliner Mauer"
    python examples/query_dewiki.py --db wikipedia_compressed.db "Quantenphysik"
    python examples/query_dewiki.py --db examples/demo.db --limit 2 "Mauer"

No 4.8 GB download at hand? Build a two-second demo database first:

    python examples/make_demo.py
    python examples/query_dewiki.py --db examples/demo.db "Mauer"

Requires: zstandard (pip install zstandard)
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import time
import urllib.request

import zstandard as zstd

HF_URL = ("https://huggingface.co/datasets/sauerkrieger/dewiki-sqlite-zstd-fts5"
          "/resolve/main/wikipedia_compressed.db")
HF_BYTES = 4_828_299_264
DEFAULT_DB = "wikipedia_compressed.db"

# bm25 column weights: the title counts 10x more than the lead sample.
SQL_SEARCH = """
    SELECT a.id, a.title, a.tier, a.chunk_id, a.offset, a.length,
           bm25(fts_titles, 10.0, 1.0) AS rank
    FROM fts_titles f
    JOIN articles a ON a.id = f.rowid
    WHERE f.fts_titles MATCH ?{tier_filter}
    ORDER BY rank
    LIMIT ?
"""


def download(url: str, dest: str, expected: int = HF_BYTES) -> str:
    """Fetch the prebuilt database once, with progress and a size check."""
    if os.path.exists(dest) and os.path.getsize(dest) == expected:
        print(f">> {dest} already present ({expected / 1e9:.2f} GB)")
        return dest
    print(f">> downloading {dest} (~{expected / 1e9:.2f} GB), one time ...")
    tmp = dest + ".part"
    with urllib.request.urlopen(url) as resp, open(tmp, "wb") as fh:
        total = int(resp.headers.get("Content-Length") or expected)
        done = 0
        started = time.time()
        while True:
            block = resp.read(8 << 20)
            if not block:
                break
            fh.write(block)
            done += len(block)
            pct = 100.0 * done / total
            print(f"\r   {done / 1e9:6.2f} / {total / 1e9:.2f} GB "
                  f"({pct:5.1f}%) {done / 1e6 / max(time.time() - started, 1e-6):5.1f} MB/s",
                  end="", flush=True)
    print()
    os.replace(tmp, dest)
    if os.path.getsize(dest) != expected:
        sys.exit(f"size mismatch: got {os.path.getsize(dest)} bytes, expected {expected}")
    return dest


def fts_literal(text: str) -> str:
    """Quote user input as an FTS5 string literal (no query syntax injection)."""
    return '"' + text.replace('"', '""') + '"'


class Reader:
    """Reads articles out of the shared zstd frames, caching the last frame."""

    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn
        self.dctx = zstd.ZstdDecompressor()
        self._chunk_id = None
        self._chunk = b""

    def frame(self, chunk_id: int) -> bytes:
        if chunk_id != self._chunk_id:
            row = self.conn.execute(
                "SELECT data FROM chunks WHERE id = ?", (chunk_id,)).fetchone()
            if row is None:
                raise KeyError(f"missing chunk {chunk_id}")
            self._chunk_id, self._chunk = chunk_id, self.dctx.decompress(row[0])
        return self._chunk

    def article(self, chunk_id: int, offset: int, length: int) -> str:
        # offset/length are BYTE offsets into the decompressed frame
        return self.frame(chunk_id)[offset:offset + length].decode("utf-8")


def search(conn: sqlite3.Connection, query: str, limit: int = 5,
           tier: int | None = 1) -> list[tuple]:
    sql = SQL_SEARCH.format(tier_filter=" AND a.tier = 1" if tier == 1 else "")
    return conn.execute(sql, (fts_literal(query), limit)).fetchall()


def main() -> None:
    ap = argparse.ArgumentParser(
        description="Full-text search over the dewiki SQLite database.")
    ap.add_argument("query", help="search text (at least 3 characters: trigram index)")
    ap.add_argument("--db", default="", help=f"existing .db file (default: ./{DEFAULT_DB}, downloaded once)")
    ap.add_argument("--limit", type=int, default=5)
    ap.add_argument("--all-tiers", action="store_true",
                    help="search Tier 2 (niche) articles as well")
    ap.add_argument("--chars", type=int, default=400, help="characters of text to print")
    args = ap.parse_args()

    if len(args.query.strip()) < 3:
        sys.exit("the trigram index needs at least 3 characters — try a longer query")

    db = args.db or download(HF_URL, DEFAULT_DB)
    if not os.path.exists(db):
        sys.exit(f"{db} not found")

    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        reader = Reader(conn)
        hits = search(conn, args.query, args.limit,
                      tier=None if args.all_tiers else 1)
        if not hits:
            print(f"no hits for {args.query!r}"
                  f"{'' if args.all_tiers else ' in Tier 1 (try --all-tiers)'}")
            return
        for i, (_id, title, tier, chunk_id, offset, length, rank) in enumerate(hits, 1):
            text = reader.article(chunk_id, offset, length)
            words = len(text.split())
            print(f"\n{i}. {title}   [tier {tier}, {words:,} words, "
                  f"chunk {chunk_id}, bm25 {rank:.2f}]")
            print("   " + " ".join(text.split())[:args.chars] + " ...")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
