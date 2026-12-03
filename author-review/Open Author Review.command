#!/bin/bash
cd "$(dirname "$0")/.." || exit 1
if curl --silent --fail http://127.0.0.1:5011/api/review >/dev/null; then
  open http://127.0.0.1:5011/
else
  .venv/bin/python author-review/serve.py --open
fi
