#!/usr/bin/env python3
"""Read-only, work-grouped triage experiment. No network or production changes."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
import math
from pathlib import Path
import re
import random
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.models import Author, AuthorCatalogBook, Book, Recommendation
from src.library_activity import work_key
from src.curated_series import load_profiles
from src.arrival_preferences import clean, features
from src.preference_scoring import PreferenceProfile, tokenize, score_catalog_item
from src.ebook_feedback import build_ebook_feedback, apply_ebook_feedback

from src.read_support import Identities, build_data, assess, credible_support

def run(session, queue):
    ids,identity,meta,read,imported,catalogs,books,recs,authors=build_data(session)
    by_author=defaultdict(list)
    for key in read:
        if key in meta: by_author[key[1]].append(meta[key])
    groups=defaultdict(list)
    for row in queue: groups[identity(row['title'],row['author'])].append(row)
    candidates=[]
    for key,rows in groups.items():
        item=meta[key]; evidence=assess(item,by_author[key[1]])
        bucket=('read_overlap' if key in read else 'supported' if evidence['same_series_reads'] or evidence['content_matches'] else
                'sample' if item['usable'] else 'metadata_needed')
        candidates.append(dict(author=item['author'],title=rows[0]['title'],key=list(key),catalog_ids=[r['catalog_book_id'] for r in rows],
            entries=len(rows),baseline=max(r['match_score'] for r in rows),series=item['series_name'] or None,
            series_position=rows[0].get('series_position'),
            read_works=len(by_author[key[1]]),bucket=bucket,**evidence))
    author_summaries=[]
    for akey in sorted({tuple(c['key'])[1] for c in candidates}):
        history=by_author[akey]; queued=[c for c in candidates if c['key'][1]==akey]
        series=Counter(r['series_name'] for r in history if r['series_name'] and not r['possible_package'])
        known=sum(bool(r['series_name']) for r in history)
        # Breadth is evidence to REVIEW broadly, not an automatic complete-backlist verdict.
        mode=('broader_review_candidate' if len(history)>=5 and len(series)>=3 else
              'scoped_review' if series else 'scope_unknown')
        author_summaries.append(dict(author=queued[0]['author'],read_works=len(history),queue_works=len(queued),
            possible_read_packages=sum(r['possible_package'] for r in history),
            described_reads=sum(r['usable'] for r in history),identified_series_reads=known,
            series=dict(series),series_coverage=round(known/max(1,len(history)),3),mode=mode,
            read_titles=sorted(r['title'] for r in history),publication_years=sorted(set().union(*(r['years'] for r in history))) if history else []))
    # One work per author held out, selected deterministically without inspecting scores.
    # All edition aliases are removed from BOTH scorers and feedback profiles.
    eligible={akey:[k for k in read if k[1]==akey and meta[k]['usable']] for akey in by_author}
    held={sorted(keys,key=lambda k:hashlib.sha256(repr(k).encode()).hexdigest())[0]
          for akey,keys in eligible.items() if len(keys)>=3 and sum(c['usable'] and c['key'][1]==akey and tuple(c['key']) not in read for c in candidates)>=3}
    excluded_raw={work_key(r.title,r.author) for r in books+recs if identity(r.title,r.author) in held}
    weights=Counter(); saved_tokens=set()
    train_books=[b for b in books if identity(b.title,b.author) not in held]
    for b in train_books:
        for t in tokenize(b.title): weights[t]+=1
    for row in catalogs:
        if row.is_read and identity(row.title,authors[row.author_id].name) not in held:
            for t in tokenize(row.categories): weights[t]+=2
            for t in tokenize(row.description): weights[t]+=.15
    for r in recs:
        if r.thumbs_up and identity(r.title,r.author) not in held:
            ts=tokenize(r.title)|tokenize(r.category); saved_tokens.update(ts)
            for t in ts: weights[t]+=4
    counts=Counter(b.author for b in train_books)
    baseline_profile=PreferenceProfile(weights,max(counts.values(),default=1),saved_tokens,max(weights.values(),default=0))
    feedback=build_ebook_feedback(session).without(excluded_raw)
    outcomes=[]; lookup={r.id:r for r in catalogs}
    for key in sorted(held):
        history=[meta[k] for k in read-held if k[1]==key[1]]
        pool=[tuple(c['key']) for c in candidates if c['key'][1]==key[1] and c['usable'] and tuple(c['key']) not in read]+[key]
        def oldscore(k):
            item=meta[k]
            row=lookup[item['catalog_ids'][0]]
            count=sum(identity(b.title,b.author)[1]==k[1] for b in train_books)+sum(r.already_read and identity(r.title,r.author)[1]==k[1] and identity(r.title,r.author) not in held for r in recs)
            old=score_catalog_item(baseline_profile,row,count)
            return apply_ebook_feedback(feedback,dict(title=item['title'],author=item['author'],description=row.description or '',categories=row.categories or '',series=row.series_name or ''),old)['match_score']
        old={k:oldscore(k) for k in pool}; new={k:assess(meta[k],history)['score'] for k in pool}
        def rank(scores): return 1+sum(v>scores[key] for k,v in scores.items() if k!=key)+.5*sum(v==scores[key] for k,v in scores.items() if k!=key)
        outcomes.append(dict(author=meta[key]['author'],heldout=meta[key]['title'],pool=len(pool),baseline_rank=rank(old),triage_rank=rank(new),baseline_percentile=round(1-(rank(old)-1)/(len(pool)-1),4),triage_percentile=round(1-(rank(new)-1)/(len(pool)-1),4)))
    differences=[x['triage_percentile']-x['baseline_percentile'] for x in outcomes]
    rng=random.Random(20261013)
    bootstrap=sorted(sum(rng.choices(differences,k=len(differences)))/len(differences) for _ in range(5000)) if differences else [0]
    sample=[]; used=Counter(); seen_series=set()
    for bucket in ('supported','sample','metadata_needed'):
        pool=sorted((c for c in candidates if c['bucket']==bucket),key=lambda c:(-c['score'],-c['read_works'],c['author'],c['title']))
        chosen=0
        for c in pool:
            group=(c['author'],c['series'])
            if used[c['author']]>=2 or (c['series'] and group in seen_series): continue
            sample.append(c);used[c['author']]+=1
            if c['series']: seen_series.add(group)
            chosen+=1
            if chosen==8: break
    return dict(interpretation=dict(reads='Imported loans, catalog is_read and explicit already_read are enjoyed reads by user instruction.',
                score='Experimental evidence-support score, not a calibrated probability. Zero means no transferable evidence; it does not mean dislike.',
                identity='Conservative title normalization, matched_book_id, shared author/work IDs and curated aliases. Packages remain separate; grouping is provisional where identity metadata is absent.',
                series='Stored catalog labels; not all are independently verified. Conflicts stay unknown. Possible packages excluded from author breadth.',
                chronology='Publication dates may describe editions. Do not infer original-publication-period preference from them.'),
                audit=dict(queue_entries=len(queue),queue_work_groups=len(groups),edition_entries_collapsed=len(queue)-len(groups),authors=len(author_summaries),
                imported_distinct_work_groups=len(imported),all_read_work_groups=len(read),
                queue_metadata=dict(described=sum(c['usable'] for c in candidates),series=sum(bool(c['series']) for c in candidates)),
                buckets=dict(Counter(c['bucket'] for c in candidates)),author_modes=dict(Counter(a['mode'] for a in author_summaries))),
                evaluation=dict(method='One deterministic read work held out per eligible author; every alias excluded from both scorers. Same-author, metadata-usable current queue as unobserved alternatives.',
                  authors=len(outcomes),baseline_mean_percentile=round(sum(x['baseline_percentile'] for x in outcomes)/max(1,len(outcomes)),4),triage_mean_percentile=round(sum(x['triage_percentile'] for x in outcomes)/max(1,len(outcomes)),4),
                  baseline_top3=sum(x['baseline_rank']<=3 for x in outcomes),triage_top3=sum(x['triage_rank']<=3 for x in outcomes),
                  paired_author_bootstrap_95_interval=[round(bootstrap[int(.025*(len(bootstrap)-1))],4),round(bootstrap[int(.975*(len(bootstrap)-1))],4)],
                  limitation='Unobserved alternatives are not disliked books. Retrospective retrieval diagnostic, not enjoyment accuracy, causal benefit, or a temporal holdout.',outcomes=outcomes),
                review_sample=sample,
                authors=sorted(author_summaries,key=lambda a:-a['queue_works']),candidates=sorted(candidates,key=lambda c:(c['author'],-c['score'],c['title'])))

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--db',default='data/bookpilot.db');p.add_argument('--queue',default='outputs/triage-queue-snapshot.json');p.add_argument('--output',default='outputs/ebook-triage-analysis.json');a=p.parse_args()
    engine=create_engine('sqlite:///'+Path(a.db).resolve().as_uri().replace('file://','file:')+'?mode=ro&uri=true')
    with Session(engine) as session: result=run(session,json.loads(Path(a.queue).read_text()))
    engine.dispose();Path(a.output).write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items() if k not in ('authors','candidates','review_sample')},indent=2))
if __name__=='__main__': main()
