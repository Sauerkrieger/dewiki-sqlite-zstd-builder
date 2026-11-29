"""Test suite for the dewiki build pipeline.

Covers what the build actually decides on:
  * STAGE 2 sanitisation (markup, appendix sections, IPA, coordinates, entities)
  * template scoping ({{Belege fehlen}}, {{Zukunft}}, {{Veraltet}} rescue)
  * Pass-0 LinkGraph (hash/normalisation agreement, redirect resolution, in-degree)
  * tier classification (schema v8)
  * end-to-end: build two dump parts, merge them, decode articles back out of
    the shared zstd frames and query the FTS5 index.

Run with:  pytest tests/test_pipeline.py
"""

from __future__ import annotations

import array
import os
import sqlite3
import sys

import pytest
import zstandard as zstd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import build_db as bdb          # noqa: E402
import build_linkgraph as blg   # noqa: E402


# --------------------------------------------------------------------- helpers

def article_body(title: str, words: int = 60) -> str:
    """Plain wikitext long enough to pass the min_words filter."""
    return f"{title} " + " ".join("wort" for _ in range(words))


def page_xml(title: str, text: str, ns: str = "0") -> str:
    return (f"<page><title>{title}</title><ns>{ns}</ns>"
            f"<revision><text>{text}</text></revision></page>")


def dump_xml(*pages: str) -> bytes:
    return (
        '<mediawiki xmlns="http://www.mediawiki.org/xml/export-0.11/">'
        + "".join(pages)
        + "</mediawiki>"
    ).encode("utf-8")


def write_dump(path, *pages: str):
    path.write_bytes(dump_xml(*pages))
    return str(path)


# ------------------------------------------------------- STAGE 2: sanitisation

def test_sanitize_strips_markup_and_keeps_prose():
    raw = ("'''Berlin''' ist die [[Hauptstadt|Hauptstadt]] von [[Deutschland]]."
           "<ref>Quelle</ref><!-- Kommentar -->")
    out = bdb.sanitize_wiki_text(raw)
    assert out == "Berlin ist die Hauptstadt von Deutschland."


def test_sanitize_decodes_nested_html_entities():
    assert bdb.sanitize_wiki_text("A &amp;amp; B") == "A & B"


def test_sanitize_drops_templates_tables_and_ipa():
    out = bdb.sanitize_wiki_text("Berlin [bɛʁˈliːn] ist {{Werbung}} gross.")
    assert "{{" not in out and "[bɛʁ" not in out
    assert out == "Berlin ist gross."

    table = "Vor\n{| class=\"wikitable\"\n|-\n| a || b\n|}\nNach"
    assert bdb.sanitize_wiki_text(table) == "Vor\n\nNach"


def test_sanitize_drops_coordinate_metadata():
    assert "°" not in bdb.sanitize_wiki_text("Ort 52° 31′ N, 13° 24′ O Ende")


def test_sanitize_removes_appendix_sections_with_subsections():
    raw = ("Einleitung\n"
           "== Einzelnachweise ==\n* Beleg\n=== Unter ===\nmehr\n"
           "== Literatur ==\nBuch\n"
           "== Weblinks ==\nhttp://example.org\n")
    assert bdb.strip_appendix_sections(raw) == "Einleitung"


def test_sanitize_keeps_bold_paragraph_structure():
    raw = "Absatz eins.\n\nAbsatz zwei."
    assert bdb.sanitize_wiki_text(raw) == "Absatz eins.\n\nAbsatz zwei."


# --------------------------------------------------- template scoping (v6/v7)

def test_cite_banner_in_lead_is_article_level():
    assert bdb._article_level_cite_banner("{{Belege fehlen}}\nText") is True


def test_cite_banner_below_heading_is_section_level():
    raw = "Lead\n\n== Abschnitt ==\n{{Belege fehlen}}\nText"
    assert bdb._article_level_cite_banner(raw) is False


def test_cite_banner_with_section_scope_keeps_page():
    raw = "Lead\n{{Belege fehlen|Grund|Dieser Abschnitt}}\nText"
    assert bdb._article_level_cite_banner(raw) is False


def test_cite_banner_with_non_section_scope_drops_page():
    raw = "Lead\n{{Belege fehlen|Grund|Der ganze Artikel}}\nText"
    assert bdb._article_level_cite_banner(raw) is True


def test_inline_zukunft_note_is_kept_but_banner_drops():
    inline = article_body("Wahl") + " naechste Wahl: 2030{{Zukunft|2030}}"
    title, text = bdb.process_page("Wahl", inline, 10, 0.5)
    assert title == "Wahl" and "2030" in text

    banner = "{{Zukunft}}\n" + article_body("Spekulation")
    assert bdb.process_page("Spekulation", banner, 10, 0.5)[1] == "quality-template"


def test_veraltet_rescues_page_from_quality_template():
    raw = "{{Werbung}}\n{{Veraltet}}\n" + article_body("Altbau")
    assert bdb.process_page("Altbau", raw, 10, 0.5)[0] == "Altbau"


# ------------------------------------------------------------- STAGE 1 filters

@pytest.mark.parametrize("title,raw,reason", [
    ("2019", article_body("2019"), "year-title"),
    ("3. Folge", article_body("Folge"), "episode-title"),
    ("Liste von Baeumen", article_body("Liste"), "list-article"),
    ("Datei:Foo.jpg", article_body("Foo"), "namespace-title"),
    ("Weiter", "#WEITERLEITUNG [[Ziel]]", "redirect"),
    ("Kurz", "nur zwei", "too-short"),
])
def test_process_page_rejects_noise(title, raw, reason):
    assert bdb.process_page(title, raw, 10, 0.5) == (None, reason)


def test_german_only_filters_document_their_scope():
    """`Liste von …` is dropped, the English `List of …` is not.

    The document-level filters are German-specific on purpose; this test pins
    that down so nobody mistakes them for a language-neutral filter.
    """
    assert bdb.process_page("Liste von Fluessen", article_body("Fluesse"), 10, 0.5)[1] == \
        "list-article"
    assert bdb.process_page("List of rivers", article_body("Rivers"), 10, 0.5)[0] == \
        "List of rivers"


def test_process_page_rejects_link_heavy_pages():
    raw = " ".join(["[[Berlin]]"] * 20) + " " + "wort " * 10
    assert bdb.process_page("Links", raw, 10, 0.5)[1] == "link-heavy"


def test_count_content_links_skips_namespaces():
    raw = "[[Berlin]] [[Datei:X.jpg]] [[Kategorie:Staedte]] [[Mond|der Mond]]"
    assert bdb.count_content_links(raw) == 2


# ------------------------------------------------------------ tier logic (v8)

def test_long_article_always_tier1():
    assert bdb.decide_tier("Lockpicking", "", bdb.TIER1_LENGTH_RESCUE, 0) == 1


def test_fiction_scope_title_is_demoted():
    assert bdb.decide_tier("Holdo (Figur)", "", 500, 500) == 2


def test_taxon_stub_is_demoted():
    raw = "{{Taxobox|taxon=Test}}\n"
    assert bdb.decide_tier("Testus", raw, bdb.TAXON_STUB_WORDS - 1, 500) == 2


def test_short_and_unlinked_is_demoted():
    assert bdb.decide_tier("Nische", "", bdb.TIER2_MIN_WORDS - 1,
                           bdb.TIER2_MIN_INDEGREE - 1) == 2


def test_short_but_linked_stays_tier1():
    assert bdb.decide_tier("Begriff", "", bdb.TIER2_MIN_WORDS - 1,
                           bdb.TIER2_MIN_INDEGREE) == 1


def test_missing_linkgraph_disables_indegree_rule():
    assert bdb.decide_tier("Nische", "", 10, None) == 1


# ------------------------------------------------------------------ LinkGraph

@pytest.mark.parametrize("raw,expected", [
    ("Berlin", "Berlin"),
    ("  berlin ", "Berlin"),
    ("mond_theorie  x", "Mond theorie x"),
    ("MOND", "MOND"),
])
def test_title_normalization_matches_linkgraph(raw, expected):
    assert bdb.norm_title(raw) == blg.norm_title(raw) == expected


@pytest.mark.parametrize("value", ["", "Berlin", "Mond (Theorie)", "Ä"])
def test_fnv1a32_matches_linkgraph(value):
    assert bdb.fnv1a32(value) == blg.fnv1a32(value)


def test_resolve_redirect_chain_follows_to_final_target():
    a, b, c = blg.fnv1a32("A"), blg.fnv1a32("B"), blg.fnv1a32("C")
    assert blg.resolve_redirect_chain({a: b, b: c}, a) == c
    assert blg.resolve_redirect_chain({}, a) == a  # not a redirect


def test_resolve_redirect_chain_is_cycle_safe():
    a, b = blg.fnv1a32("A"), blg.fnv1a32("B")
    assert blg.resolve_redirect_chain({a: b, b: a}, a) in (a, b)


def test_linkgraph_counts_redirect_resolved_indegree(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    titles = ["Berlin", "Hauptstadt"]
    (work / "part.titles.txt").write_text(
        "".join(f"{blg.fnv1a32(t):08x}\t{t}\n" for t in titles), encoding="utf-8")
    # Hauptstadt -> Berlin, plus two direct links to Berlin.
    (work / "part.redirects.txt").write_text("Hauptstadt\tBerlin\n", encoding="utf-8")
    hashes = array.array("I", [
        blg.fnv1a32("Hauptstadt"), blg.fnv1a32("Berlin"), blg.fnv1a32("Berlin")])
    with open(work / "part.links.bin", "wb") as fh:
        hashes.tofile(fh)

    graph_path = str(tmp_path / "linkgraph.db")
    blg.build_db(graph_path, str(work))

    graph = bdb.LinkGraph(graph_path)
    try:
        assert graph.indegree("Berlin") == 3   # 2 direct links + 1 via redirect
        # Redirects fold into their target: the redirect itself has no entry.
        assert graph.indegree("Hauptstadt") == 0
        assert graph.indegree("Unbekannt") == 0
    finally:
        graph.close()


# ------------------------------------------------------------------ dump mode

def test_iter_dump_pages_reads_main_namespace_only(tmp_path):
    path = write_dump(
        tmp_path / "small.xml",
        page_xml("Artikel", "Inhalt"),
        page_xml("Kategorie:Staedte", "Inhalt", ns="14"),
        page_xml("Diskussion:Artikel", "Inhalt", ns="1"),
    )
    assert list(bdb.iter_dump_pages(path)) == [("Artikel", "Inhalt")]


# ------------------------------------------- end-to-end: parts + merge + FTS

def test_build_parts_merge_and_query(tmp_path):
    part1 = write_dump(
        tmp_path / "part1.xml",
        page_xml("Alpha", article_body("Alpha")),
        page_xml("Beta", article_body("Beta")),
        page_xml("2021", article_body("2021")),        # dropped: year title
    )
    part2 = write_dump(
        tmp_path / "part2.xml",
        page_xml("Gamma", article_body("Gamma")),
        page_xml("Delta", article_body("Delta")),
    )

    part_dbs = []
    for dump in (part1, part2):
        out = dump + ".db"
        job = {"dump": dump, "out": out, "level": 3, "min_words": 10,
               "max_link_ratio": 0.5, "chunk_size": 2, "commit_every": 10,
               "linkgraph": ""}
        result = bdb._build_part(job)
        assert result["articles"] == 2
        part_dbs.append(out)

    merged = str(tmp_path / "merged.db")
    bdb.merge_parts(merged, part_dbs)

    conn = sqlite3.connect(merged)
    try:
        assert conn.execute("SELECT COUNT(*) FROM articles").fetchone()[0] == 4
        assert conn.execute("SELECT COUNT(*) FROM chunks").fetchone()[0] == 2
        assert conn.execute("PRAGMA user_version").fetchone()[0] == bdb.SCHEMA_VERSION

        rows = conn.execute(
            "SELECT title, chunk_id, offset, length, tier FROM articles ORDER BY title"
        ).fetchall()
        assert [r[0] for r in rows] == ["Alpha", "Beta", "Delta", "Gamma"]
        assert sorted({r[1] for r in rows}) == [1, 2]  # part chunks remapped, contiguous

        dctx = zstd.ZstdDecompressor()
        for title, chunk_id, offset, length, tier in rows:
            blob = conn.execute(
                "SELECT data FROM chunks WHERE id = ?", (chunk_id,)).fetchone()[0]
            text = dctx.decompress(blob)[offset:offset + length].decode("utf-8")
            assert text.startswith(title)
            assert tier == 1

        hit = conn.execute(
            "SELECT a.title FROM fts_titles f JOIN articles a ON a.id = f.rowid "
            "WHERE f.fts_titles MATCH 'Alpha'").fetchall()
        assert hit == [("Alpha",)]
    finally:
        conn.close()
