# Standalone author review

For everyday decisions, BookPilot now provides **Research** directly in its main
**Ebooks** author view. It reuses the cached provider results and reviewed artifacts
described below. The standalone page remains available for preparing editorial
reviews. Researched descriptions also follow saved titles into **To Read**.

A reusable local review page, separate from BookPilot's Flask app, navigation,
and templates. It uses BookPilot's existing ebook feedback endpoint for Save
and Pass, and its existing already-read endpoint; it opens the database read-only to display current decisions. No
library searches, loans, or holds are submitted by this page.

## Open the current review

Double-click `Open Author Review.command`, or run from the project root:

```sh
.venv/bin/python author-review/serve.py --open
```

The page runs at http://127.0.0.1:5011/. BookPilot must be running on port 5000
for decisions to persist. Keep the launcher's terminal open while reviewing;
Ctrl-C stops the standalone page.

Search by title or story, work through the default **To review** view, and use
**All books**, **Saved**, **Passed**, or **Already read** to revisit decisions. Choose
an author with the author selector. Click/focus a row
and press S to save, P to pass, R to mark already read, or arrow keys to move. The page updates only
after BookPilot confirms success. Refresh reads decisions made elsewhere.

## Reuse for another prolific author

Create a private JSON file in `author-review/reviews/` with this shape:

```json
{
  "author": "Author name matching BookPilot",
  "format": "ebook",
  "books": [
    {
      "rank": 1,
      "catalog_id": 123,
      "title": "Exact current catalog title",
      "story": "A concise, researched premise.",
      "source": "https://publisher.example/book"
    }
  ]
}
```

Restart the server after adding the file; it appears in the author selector.
Use `--review author-review/reviews/another-author.json` to change the default author.
Review files
are ignored by Git; the layout, server, launcher, and tests are retained as the
reusable design. Rankings are supplied in the review data; the synopsis research pilot uses existing ebook scores.

For a series review, add a `groups` array with `id`, `rank`, `title`, `story`,
`fit`, and optional `note`. Each book references its `group_id` and has a
`position` in reading order. `display_title` can show the verified book title
while `title` stays the exact catalog identity used for feedback. `aliases`
contains titles of duplicate editions of the **same work**, never the component
titles of a collection. Groups rank once; each book keeps its own actions.
Explain overlapping collections and missing volumes in group notes. Preserve
source URLs and explicitly label any synopsis that cannot be verified.

The review keeps `fit` as editorial ranking context but does not display it.
To carry verified groupings into BookPilot, give genuine series groups an explicit
`series_name` and every member a positive integer `position`. Optional `members`
entries (`title`, `position`) can cover already-read volumes outside the queue.
Do not assign series names to unrelated standalones or publishing lines.

```sh
.venv/bin/python scripts/import_author_series_review.py author-review/reviews/example-author.json
.venv/bin/python scripts/import_author_series_review.py author-review/reviews/example-author.json --apply
```

The first command previews membership changes. Applying backs up the database,
updates catalog memberships, and stores the researched summaries in BookPilot.
To Read uses those summaries above saved series books in reading order; the
series and individual descriptions are collapsed by default. The ebook queue
excludes saved and passed works, including verified duplicate-edition aliases;
To Read remains the place to revisit saved titles. The
series progress list counts distinct works, not duplicate editions. Feedback
and read flags are preserved. The main app does not depend on this mini-server
or its private review file being available afterward.

A missing/renamed catalog entry or an already-read, duplicate, or language
exclusion disables its controls so the review does not overturn technical
exclusions. Save/Pass updates the existing ebook decision, including when you
change a prior choice. The read state also checks reading history and read
feedback across formats. Already read is distinct from Pass and does not submit
a negative taste vote. This page changes ebook feedback only.

## Verify

```sh
.venv/bin/python author-review/test_server.py
node --check author-review/app.js
```

Tests use a temporary database and fake BookPilot endpoint. They never submit
feedback to the real reading database.

## Design rule

Use a plain page title. Do not add eyebrows, decorative subtitles, or taglines
on this review page or any other BookPilot interface. Keep functional story
descriptions, controls, and status text.

## Synopsis research

Generate a review from only an author's current ebook recommendation queue:

```sh
.venv/bin/python scripts/research_author_review.py --author 'Example Author' --provider combined
```

Supported providers are `googlebooks`, `hardcover`, and `combined`. The combined
pass reuses cached Google Books descriptions and makes bounded Hardcover requests
for descriptions and series relationships. It never makes fresh Google requests.
Each displayed book retains the selected source link. Existing ebook scores set
order; series overviews use source descriptions or member-book excerpts. These
are candidate groupings, not verified memberships for the import command.

Title and author matches are required. Google results must be English; Hardcover
rejects known non-English-only records and records missing language metadata as
unknown. Matching Hardcover work IDs can consolidate differently labeled editions.
Collections remain separate from their component novels. Conflicting memberships
remain unresolved. The pilot does not expand an author bibliography, add absent
series volumes, change catalog membership, or submit reading decisions.

The output is a private review JSON under `author-review/reviews/` and a private
audit under `outputs/author-research/`. Restart the standalone server after adding
or rebuilding a review. Cached responses, reviews, audits, databases, and personal
reading decisions are ignored by Git.

### Request limits

Fresh Google requests are limited to ten per run by default, two seconds apart.
Hardcover requests use batches of five queued titles, two seconds apart.
`--max-new-lookups` accepts 0–25 requests. Both stop fresh calls on rate-limit or
authentication failures. Hardcover also stops on unexpected responses. Rerunning
reuses completed cache entries. `--offline` prevents fresh requests.

An optional `GOOGLE_BOOKS_API_KEY` or `GOOGLE_API_KEY` in `.env.local` identifies
your Google project. Hardcover uses `HARDCOVER_API_TOKEN`. Credentials are never
written into review data or audits. `--queue /path/to/snapshot.json` can pin an
input for comparison. For Google only, `--probe-response /path/to/error.json`
records an earlier quota/auth failure and prevents retrying it during that run.

### Open Library fallback

Fill only entries marked unresolved in an existing review:

```sh
.venv/bin/python scripts/test_openlibrary_synopses.py author-review/reviews/example-author.json --apply
```

The fallback uses existing catalog work IDs, then ISBN editions when the work
has no accepted description. It verifies titles and linked author names and
accepts string or `{value: ...}` descriptions. Known non-English records and
detected Dutch descriptions are rejected. The Dutch check is deliberately narrow,
not a general language detector. No title searches, bibliography expansion,
translation, or LLM calls are made. Prior descriptions, rankings, audience
exclusions, and BookPilot decisions are preserved.

Matching responses, including empty records, are cached. Live requests are serial,
two seconds apart, and capped at 50 including author/ISBN requests. Rate-limit,
authentication, and unexpected-response errors stop fresh requests without retry.
`--max-calls 0` evaluates cached responses only. Omit `--apply` to write an audit
without updating the review.

### Recommendation exclusions

Explicit content exclusions are stored in BookPilot's private
`recommendation_content_exclusions` SystemMetadata policy. Both recommendation
APIs apply author/title/series exclusions independently of taste feedback.
Existing catalog records and reading decisions are preserved.

Ebook Save, Pass, and Already read decisions also exclude matching works from
audiobook discovery, including known curated edition aliases. These decisions
are not copied into audiobook feedback. The audiobook tab refreshes when opened
or refocused so decisions from standalone author pages are picked up.
