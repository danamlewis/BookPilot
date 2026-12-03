"""Bounded, revision-aware cache for expensive local recommendation responses."""
from collections import OrderedDict
from pathlib import Path
import threading


def file_revision(path):
    try:
        stat = Path(path).stat()
        return stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns
    except FileNotFoundError:
        return None


def ebook_revision(database, root):
    """SQLite commits change the database or WAL; research saves replace JSON files."""
    database = Path(database)
    research = Path(root) / 'outputs/integrated-research'
    return (str(database.resolve()), file_revision(database),
            file_revision(str(database) + '-wal'),
            tuple((p.name, file_revision(p)) for p in sorted(research.glob('*.json'))))


class RecommendationResponseCache:
    def __init__(self, limit=4):
        self.limit = limit
        self.values = OrderedDict()
        self.lock = threading.Lock()

    def get_or_compute(self, scope, revision, compute):
        # Single flight: concurrent readers share one completed calculation.
        with self.lock:
            before = revision()
            key = (scope, before)
            if key in self.values:
                self.values.move_to_end(key)
                return self.values[key], True
            value, cacheable = compute()
            if cacheable and revision() == before:
                self.values[key] = value
                while len(self.values) > self.limit:
                    self.values.popitem(last=False)
            return value, False
