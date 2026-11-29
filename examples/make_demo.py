#!/usr/bin/env python3
"""Build a tiny demo database with the real pipeline — no dump, no download.

Writes examples/demo.db (a few KB, same schema as the published 4.8 GB file)
from synthetic wikitext, so the query example is runnable in seconds:

    python examples/make_demo.py
    python examples/query_dewiki.py --db examples/demo.db "Mauer"

The texts are written by hand for this demo; they are not Wikipedia content.
"""

from __future__ import annotations

import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import build_db as bdb  # noqa: E402

DEMO_PAGES: list[tuple[str, str]] = [
    ("Berliner Mauer", """
Die '''Berliner Mauer''' war ein Grenzbauwerk, das von 1961 bis 1989 die Stadt
[[Berlin]] in einen Ost- und einen Westteil trennte. Sie bestand aus Beton-
elementen, Stacheldraht und einem Sperrstreifen und war Teil der innerdeutschen
Grenze.<ref>Chronik des Mauerbaus, 1961</ref>

== Bau ==
Mit dem Bau begann die DDR am 13. August 1961. Zunächst wurden Rollen mit
Stacheldraht verlegt, wenig später folgten Betonelemente, die zu einer
durchgehenden Wand aufgeschichtet wurden. An markanten Abschnitten entstanden
Beobachtungstürme und Kontrollpunkte, darunter der bekannte Grenzübergang
Checkpoint Charlie.<!-- Beleg folgt -->

== Fall ==
Am 9. November 1989 wurde die Mauer geöffnet. Tausende Menschen überquerten
die Grenzübergänge, und in den folgenden Monaten verschwand das Bauwerk
weitgehend aus dem Stadtbild.

== Einzelnachweise ==
Bundeszentrale für politische Bildung, Dossier Mauerbau.
"""),
    ("Quantenphysik", """
Die '''Quantenphysik''' ist das Teilgebiet der Physik, das das Verhalten von
Materie und Strahlung auf der Ebene einzelner Atome, Elektronen und Photonen
beschreibt. Sie beruht auf der Quantenmechanik und hat zahlreiche technische
Anwendungen hervorgebracht.<ref>Einführung in die Quantenmechanik</ref>

Charakteristisch sind die Quantisierung von Energie und Ladung sowie die
Unschärferelation. Anders als die klassische Physik liefert die Quantenphysik
für viele Messgrößen nur Wahrscheinlichkeitsverteilungen statt exakter Werte.

== Anwendungen ==
Halbleiter, Laser und die Magnetresonanztomographie beruhen auf quanten-
physikalischen Effekten. Auch die Quantencomputer-Forschung zählt dazu.

== Literatur ==
Lehrbuch der Quantenmechanik, Kapitel 1 bis 4.
"""),
    ("Datenbank", """
Eine '''Datenbank''' ist ein organisiertes System zur dauerhaften Speicherung
von Daten. Sie besteht aus Tabellen, Datensätzen und einem Zugriffsprogramm,
das die Konsistenz der Inhalte sicherstellt.<ref>Grundlagen der Datenbanken</ref>

Man unterscheidet relationale Datenbanken, die Daten in Tabellen mit festen
Spalten ablegen, von dokumentenorientierten Systemen, die flexiblere Strukturen
erlauben. Abfragesprache relationaler Systeme ist in der Regel SQL.

== Volltextsuche ==
Viele Datenbanken unterstützen Volltextindizes. Die SQLite-Erweiterung FTS5
speichert dazu eine invertierte Liste von Wörtern oder, mit dem Trigramm-
Tokenizer, von Zeichenfolgen der Länge drei.

== Weblinks ==
http://example.org/datenbanken
"""),
    ("Pizza", """
'''Pizza''' ist ein flacher, meist runder Teigfladen, der mit Tomaten, Käse und
weiteren Zutaten belegt und im Ofen gebacken wird. Sie stammt aus der
italienischen Küche und ist heute weltweit verbreitet.<ref>Geschichte der Pizza</ref>

Der Teig besteht aus Mehl, Wasser, Salz und Hefe und wird vor dem Backen
mehrere Stunden geführt. Die klassische Pizza Margherita wird mit Tomaten,
Mozzarella und Basilikum zubereitet und gilt als Beispiel der neapolitanischen
Tradition.

== Varianten ==
Bekannt sind außerdem die Pizza Marinara, die ohne Käse auskommt, sowie
regionale Formen mit dickerem Teig, die in manchen Ländern als Blechpizza
angeboten werden. Die Bezeichnung ist in einigen Ländern geschützt.
"""),
    ("Liste von Mauern", """
Diese Seite sammelt Mauern. Sie wird nicht als Artikel geführt und demonstriert,
dass Titel mit dem Muster Liste von ... vom Filter verworfen werden.
"""),
]


def main() -> None:
    out = os.path.join(HERE, "demo.db")
    bdb.build(out, DEMO_PAGES, level=9, commit_every=10, min_words=50,
              chunk_size=2, max_link_ratio=0.5, indegree_fn=None)
    print(f">> demo database: {out}")
    print("   query it with: python examples/query_dewiki.py --db examples/demo.db Mauer")


if __name__ == "__main__":
    main()
