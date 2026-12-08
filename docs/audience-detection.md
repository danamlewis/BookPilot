# Catalog audience detection

Run `.venv/bin/python scripts/audit_catalog_audiences.py` from the project root.
The command reads the existing SQLite database in read-only mode and writes
`outputs/catalog-audience-audit.json` plus an expandable HTML review. It makes
no network requests, migrations, deletions, passes, read marks, or metadata edits.
Use `--database PATH` and `--output PATH` to audit another local snapshot.

Labels are juvenile, young_adult, adult, mixed, and unknown. Juvenile includes
fiction and nonfiction; it is an audience label, not a genre. Unknown does not
mean adult or unread. Counts refer to catalog entries, including editions,
collections, history matches, and entries absent from current recommendations.

Evidence comes from explicit audience categories, bounded reader age ranges,
and wording aimed at readers. Generic children/teen characters, school settings,
and generic Fiction categories are insufficient. YA is kept separate; conflicting
signals receive mixed/review. Curated author-scoped series references retain
source URLs and can override broad catalog categories. The public release ships with an empty reference list.

Groups use catalog series names, explicit numbered title annotations, or verified
series/title mappings. They never use author-wide audience assumptions. At least
two distinct consistently labeled works are required to infer the audience of
unlabeled siblings; inferred labels have medium confidence. A single labeled
volume flags its group for review but leaves siblings unknown. Conflicting
series audiences prevent propagation. The JSON includes all unknown entries
and every series group, while HTML concentrates on labeled entries.

This is a conservative first pass, not an exhaustive classifier: most current
entries lack audience evidence, and title/author metadata may itself be wrong.
Verify matches in the report before using them to hide or remove books.
The existing `scripts/detect_childrens_books.py` now delegates to the shared
detector and excludes YA; the separate legacy deletion script still deletes
catalog rows when explicitly run in apply mode. The audit never runs that script.

Test with `.venv/bin/python -m unittest tests.test_audience`.

## Persistent exclusions

A locally approved report can be applied through `src.audience_preferences`.
`recommendation_audience_exclusions` in SystemMetadata stores excluded audience
labels chosen by the reader, normalized author/title pairs, and author-scoped series names. Existing
matching ebook and audiobook feedback rows are passed and unsaved. Catalog rows
and read history are preserved. Report-approved conflicting titles remain
excluded, but new conflicting or unknown classifications are not automatically
excluded. Both recommendation generators apply this preference, including
consistent series inference. Author discovery rejects matching titles or audience
metadata before inserting them, and final author-check results exclude surviving
catalog entries of these audiences. No new database columns are required.
