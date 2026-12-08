"""Remember firm discovery rejections without imposing author/work limits."""
from datetime import datetime
import hashlib
import json
from .models import CatalogWorkInspection


def listing_fingerprint(work):
    # Retained for diagnostics; changed metadata never resets a rejection.
    return hashlib.sha256(json.dumps(work, sort_keys=True, ensure_ascii=False,
                                     default=str).encode()).hexdigest()


class WorkInspectionLedger:
    def __init__(self, session, author_id, now=None):
        self.session = session
        self.author_id = author_id
        self.now = now or datetime.utcnow()
        self.rows = {row.work_key:row for row in session.query(CatalogWorkInspection).filter_by(author_id=author_id)}

    def reusable(self, work):
        row = self.rows.get(work.get('key'))
        return bool(row and row.reason in ('old_publication', 'old_edition', 'non_english'))

    def remember(self, work, reason, publication_year=None):
        key = work['key']
        row = self.rows.get(key)
        if row is None:
            row = CatalogWorkInspection(author_id=self.author_id, work_key=key)
            self.session.add(row)
            self.rows[key] = row
        row.fingerprint = listing_fingerprint(work)
        row.reason = reason
        row.publication_year = publication_year
        row.checked_at = self.now
        # Legacy schema field: kept for compatibility, never consulted.
        row.retry_at = datetime.max

    def forget(self, key):
        row = self.rows.pop(key, None)
        if row is not None:
            self.session.delete(row)
