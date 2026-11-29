# Database schema

Everything the app or a RAG pipeline needs to know about the `.db` file. The
schema is created by `build_db.py` (`SCHEMA`, `FTS_SCHEMA`, `SCHEMA_VERSION`);
a file written by an older pipeline is rejected by the `user_version` check.

```sql
PRAGMA user_version;   -- expected: 8
```

## Tables

### `chunks`

```sql
CREATE TABLE chunks (
    id   INTEGER PRIMARY KEY,
    data BLOB NOT NULL
);
```

One row = **one Zstandard frame**, not one article. Each frame holds the
concatenated UTF-8 text of `chunk_size` (100–200) articles. This is the whole
point of the format: a single frame header and a single dictionary for a
hundred articles instead of a hundred tiny frames, while a decoder only ever
holds one frame in memory (≈ a few hundred KB decompressed).

Frames are written by `make_compressor()`:

| zstd level | configuration |
|---|---|
| 1–18 | plain `ZstdCompressor(level=…)` |
| 19 | `window_log=23` (8 MB) + long-distance matching |

`window_log` is deliberately capped at 23. The default decoder limit is 2^27,
so every frame decompresses with a plain `ZSTD_decompress` — no streaming
window negotiation, no pathological RAM use on a phone.

### `articles`

```sql
CREATE TABLE articles (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    title          TEXT UNIQUE,
    content_sample TEXT,
    chunk_id       INTEGER NOT NULL,
    offset         INTEGER NOT NULL,
    length         INTEGER NOT NULL,
    tier           INTEGER NOT NULL DEFAULT 1
);
```

| column | meaning |
|---|---|
| `title` | article title, unchanged from the dump (main namespace only) |
| `content_sample` | first 300 characters of the cleaned text, newlines folded to spaces — the lead preview in search results |
| `chunk_id` | → `chunks.id` |
| `offset` | **byte** offset of the article inside the *decompressed* frame (not characters) |
| `length` | **byte** length of the article inside the decompressed frame |
| `tier` | `1` = RAG-visible core, `2` = niche (Reader-only), see below |

Reading one article therefore needs exactly two lookups:

```python
row = conn.execute(
    "SELECT title, chunk_id, offset, length FROM articles WHERE title = ?", ("Berlin",)
).fetchone()
blob = conn.execute("SELECT data FROM chunks WHERE id = ?", (row[1],)).fetchone()[0]
text = zstd.ZstdDecompressor().decompress(blob)[row[2]:row[2] + row[3]].decode("utf-8")
```

`offset`/`length` are bytes because the frame is a byte stream. Slicing the
*decoded* string with them corrupts any article containing non-ASCII text —
which is all of them.

### `fts_titles`

```sql
CREATE VIRTUAL TABLE fts_titles USING fts5(
    title,
    content_sample,
    content='articles',
    content_rowid='id',
    tokenize='trigram'
);
```

An **external-content** FTS5 table: it stores only the inverted index, the
column values are read from `articles` on demand. Nothing is duplicated, which
is what makes a full-text index over 2.66M articles affordable next to the
compressed text.

Consequences you have to respect when querying:

- **Join on `rowid`.** `fts_titles.rowid` *is* `articles.id`.
  `SELECT ... FROM fts_titles f JOIN articles a ON a.id = f.rowid`.
- **Never select the text columns from `fts_titles` expecting raw text** — they
  are proxied to `articles`, so the value you get is the stored column, not a
  snippet. Build snippets yourself from the decompressed text.
- **`tokenize='trigram'`** means `MATCH` performs *substring* matching on
  3-character windows: `mauer` hits “Berliner Mauer” mid-word, which is the
  lexical base for typo-tolerant search. The flip side: **queries shorter than
  3 characters produce no trigrams and can never match**, and prefix queries
  need a prefix of at least 3 characters (SQLite ≥ 3.45).
- Quote user input as an FTS5 string literal (`"…"` with `""` escaping) unless
  you deliberately want to pass FTS5 query syntax through.

Ranking used by the app and the example: title weighted 10×.

```sql
SELECT a.id, a.title, bm25(fts_titles, 10.0, 1.0) AS rank
FROM fts_titles f JOIN articles a ON a.id = f.rowid
WHERE f.fts_titles MATCH ? AND a.tier = 1
ORDER BY rank LIMIT 20;
```

## Tier classification (schema v8)

`tier` is a build-time decision in `decide_tier()`; it is not recalculated at
query time.

| rule | result |
|---|---|
| ≥ 2000 words | **1** — depth is the quality signal, always RAG-visible |
| `{{Taxobox}}` page below 150 words | **2** — taxonomy stub |
| title ends in `(Figur)`, `(Figuren)`, `(Orte)`, `(Handlung)`, … or a franchise category | **2** — plot/franchise page |
| < 300 words **and** < 4 incoming links | **2** — niche |
| everything else | **1** |

Incoming links come from the Pass-0 link graph (`build_linkgraph.py`). Without
a graph every page is classified as if it had enough links.

Tier 1 is the default for RAG candidates. Tier 2 pages are **not deleted** —
they stay searchable and readable, they are just kept out of the top-N
candidate window that a chat prompt has room for. A full-text UI should search
both tiers.

## Link graph (intermediate, separate file)

`build_linkgraph.py` writes its own small database (default
`wiki_build/linkgraph.db`), which is *not* part of the shipped `.db`:

```sql
CREATE TABLE targets (
    h        INTEGER PRIMARY KEY,  -- fnv1a32(norm_title(title))
    indegree INTEGER NOT NULL
);
```

`fnv1a32` and `norm_title` **must be identical** in `build_linkgraph.py` and
`build_db.py` — the pipeline keys the graph by the hash, so a divergence
silently yields indegree 0 everywhere. `norm_title` uppercases only the *first*
character (MediaWiki semantics): `berlin` → `Berlin`, but `MOND` ≠ `Mond`.
Redirects are resolved to their final target (cycle-safe, max 16 hops) before
counting, so a redirect has no entry of its own.

## Physical layout / sizes

The published German database (`sauerkrieger/dewiki-sqlite-zstd-fts5`):

| property | value |
|---|---|
| file size | 4,828,299,264 bytes (≈ 4.83 GB) |
| sha256 | `b3afbde36a9eafe97d31c09efe2a78cfee3297eb9b76571f1898102847906b70` |
| articles | 2,660,620 |
| chunks (zstd frames) | 13,504 |
| `user_version` | 8 |

There are no secondary indexes besides the primary keys and the FTS index —
`title` lookups use the `UNIQUE` index, everything else is a scan. That is
deliberate: every index would cost space that the compressed text needs.

## Maintenance

The FTS index is built/refreshed by `merge_parts()` with the standard external-
content commands:

```sql
INSERT INTO fts_titles(fts_titles) VALUES('rebuild');   -- reindex from articles
INSERT INTO fts_titles(fts_titles) VALUES('optimize');  -- merge b-trees
VACUUM;                                                 -- compact the file
```

If you modify `articles` yourself, run `rebuild` afterwards, otherwise the
index and the table disagree.

## Versioning

`PRAGMA user_version` carries the pipeline schema version (`8` for tier
filters). `build_db.py` stamps it on every file it writes, and part databases
with a different version are rebuilt rather than merged. A reader should treat
a missing `tier` column as “everything is Tier 1” — that is what the Android
app does when it opens a legacy database.
