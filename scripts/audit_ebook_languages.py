#!/usr/bin/env python3
"""Report-only language audit of a saved /api/recommendations/ebook response."""
import argparse
import json
import html
import sys
from collections import Counter
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Book, Recommendation
from src.personal_language_cleanup import get_training_examples
from src.personal_language_review import PersonalLanguageModel, normalize_language_title
from src.language_evidence import CachedLanguageEvidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input', type=Path)
    parser.add_argument('--db', default='data/bookpilot.db')
    parser.add_argument('--output', type=Path, default=Path('outputs/ebook-language-audit.json'))
    args = parser.parse_args()
    records = json.loads(args.input.read_text())['recommendations']
    # SQLite read-only URI: the audit cannot alter user data.
    engine = create_engine(f'sqlite:///file:{Path(args.db).resolve()}?mode=ro&uri=true')
    with Session(engine) as session:
        reads = session.query(Book).all()
        model = PersonalLanguageModel(get_training_examples(session), [b.title for b in reads])
        confirmed = {(r.author.casefold(), normalize_language_title(r.title)) for r in session.query(Recommendation).filter_by(language_flag_source='review_english').all()}
        evidence = CachedLanguageEvidence()
        flagged = []; counts = Counter()
        for rec in records:
            if (rec['author'].casefold(), normalize_language_title(rec['title'])) in confirmed:
                counts['english_evidence'] += 1
                continue
            codes = evidence.codes(rec['title'], rec.get('isbn'), rec.get('open_library_key'))
            assessment = model.assess(rec['title'], edition_languages=codes, metadata_checked=True)
            status = ('likely_non_english' if assessment.confidence == 'high' else
                      'unverified' if assessment.reasons == ('No verified language metadata for this title/edition',) else
                      'uncertain' if assessment.confidence == 'medium' else 'english_evidence')
            counts[status] += 1
            if status != 'english_evidence':
                flagged.append({k: rec.get(k) for k in ('catalog_book_id', 'title', 'author')} | {
                    'status': status, 'reasons': list(assessment.reasons), 'language_codes': sorted(codes), 'title_only_confidence': model.assess(rec['title']).confidence, 'title_only_reasons': list(model.assess(rec['title']).reasons)})
        # Reads are a regression set, not proof of English; test title rules without metadata.
        read_flags = [{'title': b.title, 'author': b.author, 'confidence': a.confidence, 'reasons': list(a.reasons)}
                      for b in reads if (a := model.assess(b.title)).confidence != 'none']
    result = {'total': len(records), 'counts': dict(counts), 'read_history_total': len(reads),
              'read_history_flags': read_flags, 'flagged': flagged,
              'notes': 'Read-only audit. Cached metadata may be incomplete or stale; unverified is not a non-English finding.'}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2))
    sections = []
    for status, label in [('likely_non_english', 'Strong title-language findings'),
                          ('uncertain', 'Review candidates'), ('unverified', 'Insufficient evidence — not a foreign-language finding')]:
        items = [r for r in flagged if r['status'] == status]
        rows = ''.join('<tr><td>' + '</td><td>'.join(html.escape(str(value)) for value in
                       (r['title'], r['author'], '; '.join(r['reasons']))) + '</td></tr>' for r in items)
        sections.append(f'<details {"open" if status != "unverified" else ""}><summary>{label} ({len(items)})</summary>'
                        '<table><thead><tr><th>Title</th><th>Author</th><th>Evidence</th></tr></thead><tbody>' + rows + '</tbody></table></details>')
    args.output.with_suffix('.html').write_text(
        '<!doctype html><html lang="en"><meta charset="utf-8"><title>BookPilot language audit</title>'
        '<style>body{font:16px system-ui;max-width:1100px;margin:40px auto;padding:0 20px;color:#222}table{border-collapse:collapse;width:100%}'
        'td,th{text-align:left;padding:10px;border-bottom:1px solid #ddd}summary{font-weight:600;padding:20px 0;cursor:pointer}</style>'
        '<p><a href="http://127.0.0.1:5000/language-review">Review: keep English titles and remove the rest</a></p>'
        f'<h1>BookPilot ebook language audit</h1><p>{len(records):,} recommendations checked. No books changed.</p>'
        '<p>Title text is checked locally. Edition metadata corroborates it or raises a conflict. '
        'Model support scores are not probabilities of correctness. Cached metadata can be incomplete or stale.</p>'
        f'<p>History regression check: {len(read_flags)} title flags across {len(reads)} imported entries.</p>' + ''.join(sections) + '</html>')
    print(json.dumps({k: v for k, v in result.items() if k not in ('flagged', 'read_history_flags')}, indent=2))
    for item in flagged:
        if item['status'] != 'unverified': print(item['status'], item['author'], '—', item['title'], ':', '; '.join(item['reasons']))
    print('READ HISTORY FLAGS:', json.dumps(read_flags, ensure_ascii=False))


if __name__ == '__main__':
    main()
