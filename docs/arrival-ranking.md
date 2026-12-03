# Arrival ranking

Each installation starts with an empty feedback history and no excluded library tags. Add tags in Settings to exclude them from library discovery. The ranker learns from decisions recorded in that installation. Save and confirmed Hold/Borrow are positive
selection signals; Pass is a negative selection signal. Read history provides
separate supporting evidence. These signals describe choices, rather than
enjoyment or completion. Pending handoffs, language exclusions, duplicate
editions, course products, and unreviewed arrivals are not dislikes or confirmed
selections.

The existing ranking combines familiar-author evidence, overlap with reading
history, nearby selections, and repeated similar passes. Experimental models
compare a regularized text classifier and author-diverse nearest neighbors.
Missing descriptions and insufficient feedback retain the existing score.
Personal match scores are not calibrated percentages.

Use **Library arrivals → Sort arrivals → Experimental ranking** to compare the
new residual hybrid with **Best match first**, the current default. The
experimental option applies to unfamiliar authors and keeps existing Save,
Pass, already-read, library activity, language, and duplicate decisions.

## Evaluation

The evaluation uses a read-only SQLite connection. Copy the database with
SQLite's backup API first if you need a reproducible snapshot while BookPilot
is running. The database, individual predictions, and JSON results remain
gitignored. Reports contain personal titles and authors; keep them local.

```bash
.venv/bin/python scripts/evaluate_arrival_ranker.py \
  --db data/arrival-ranking-evaluation.db --stage tune \
  --output data/arrival-ranking-selection.json

.venv/bin/python scripts/evaluate_arrival_ranker.py \
  --db data/arrival-ranking-evaluation.db --stage test \
  --selection data/arrival-ranking-selection.json \
  --output data/arrival-ranking-holdout.json

.venv/bin/python scripts/evaluate_arrival_ranker.py \
  --db data/arrival-ranking-evaluation.db --stage nested \
  --output data/arrival-ranking-residual-nested.json
```

The first stage reserves **all** new-author discovery authors, including authors
whose arrivals have no feedback. Five author-grouped folds repeated with three
seeds select model settings from other authors. All formats, reads, author
aliases, and library copies of a held-out author's books leave training together.
Vocabulary and IDF are rebuilt within each training split. The test stage
checks the frozen training fingerprint before fitting and opens the arrivals
outcomes only after selection. Its comparator is the full shipped feedback
ranking, rather than the older reading-history-only score.

The nested stage is explicitly a retest on the reused arrivals cohort. It
allows training on other library authors' decisions, while removing each outer
test author from both fitting and inner selection of the hybrid settings.
This estimates transfer after receiving library feedback, rather than what
could have been predicted before receiving any such feedback. A residual
hybrid adds centered content evidence to the current score, preserving the
reading-history signal. Inner validation can choose the existing ranker when
none of the candidates improves it.

Predictions for currently undecided discoveries are preserved separately for a
future check. That check reads stored scores and later choices without fitting
again:

```bash
.venv/bin/python scripts/evaluate_arrival_ranker.py \
  --db data/bookpilot.db --stage prospective \
  --selection data/arrival-ranking-residual-nested.json \
  --output data/arrival-ranking-prospective-forecast.json

.venv/bin/python scripts/evaluate_arrival_ranker.py \
  --db data/bookpilot.db --stage prospective-test \
  --selection data/arrival-ranking-prospective-forecast.json \
  --output data/arrival-ranking-prospective-check.json
```

Prospective recording refuses to overwrite an existing forecast file. Choose a
new output filename to add a later cohort; preserve earlier files for testing.

Interpret AUC as the probability that a selected work ranks above an explicitly
passed work, counting ties as half. Average precision and first-ten selection
counts describe the reviewed cohort, not the entire discovery pool. Paired
bootstrap samples authors, including their aliases, rather than treating all
positive/negative pairs as independent observations.

## Private arrival settings

BookPilot reads optional advanced arrival rules from the `library_arrival_preferences` entry in the local database’s `system_metadata` table. A fresh database has no entry. Backing up and restoring `data/bookpilot.db` carries these settings along with the library tag list and reading decisions.

Each rule in `themes` or `exceptions` has a display `label` and a lowercase regular expression in `pattern`, a list of lowercase catalog `tags`, or both. When both are present, the text pattern and a tag must match. A theme can move a discovery to Excluded. Matching exceptions, a familiar author, or an existing selection keep it visible. The optional `unfamiliar_tags` list applies a stricter tag rule for unfamiliar authors. Entries in `conditional_tags` defer to these story rules when the same tag also appears in Settings. Ordinary tag exclusions can be edited in **Settings → Excluded Library tags**.
