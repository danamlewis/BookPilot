"""On-demand research for the existing ebook queue; no catalog or decision writes."""
from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import threading
from urllib.parse import urlsplit
from .author_research import GoogleSynopsisLookup, title_key, excerpt, plain_description
from .hardcover_research import HardcoverSynopsisLookup
from .openlibrary_research import OpenLibrarySynopsisLookup, foreign_description
from .synopsis_lookup import SynopsisLookup, accepted, quality
from .models import AuthorCatalogBook, Author, Recommendation
from .read_support import build_data, possible_package
from .curated_series import load_profiles

_LOCK = threading.Lock()

def safe_source(value):
    try:
        url = urlsplit(value or '')
        return value if url.scheme == 'https' and url.hostname and not url.username and not url.password else None
    except ValueError:
        return None

def store_path(root, author):
    return Path(root)/'outputs/integrated-research'/(sha256(author.casefold().strip().encode()).hexdigest()+'.json')

def read_json(path, default):
    try:
        value=json.loads(Path(path).read_text())
        return value if isinstance(value,type(default)) else default
    except (OSError, ValueError): return default

def lookup_factory(root, author, live=False, token=''):
    google=GoogleSynopsisLookup(Path(root)/'data/cache/author-research/googlebooks',
        legacy_cache=Path(root)/'data/cache/googlebooks',author=author,offline=not live,max_calls=6,
        api_key=os.environ.get('GOOGLE_BOOKS_API_KEY') or None)
    hardcover=HardcoverSynopsisLookup(Path(root)/'data/cache/author-research/hardcover',
        offline=not live,token=token,max_calls=1)
    openlibrary=OpenLibrarySynopsisLookup(Path(root)/'data/cache/author-research/openlibrary',
        legacy_cache=Path(root)/'data/cache/openlibrary',offline=not live,max_calls=8)
    return SynopsisLookup(google,hardcover,openlibrary,offline=not live)


def needs_description(book):
    return quality(book) < 50


def catalog_synopsis(book, author):
    """Reuse metadata already attached to this exact catalog identity."""
    text=plain_description(book.description)
    source=None
    if re.fullmatch(r'/works/OL\d+W',book.open_library_key or ''):
        source='https://openlibrary.org'+book.open_library_key
    elif book.google_books_id and re.fullmatch(r'[\w-]+',book.google_books_id):
        source='https://books.google.com/books?id='+book.google_books_id
    if not text or not source or foreign_description(text):return None
    return dict(status='synopsis' if len(text.split())>=50 else 'brief',description=text,
                matched_title=book.title,matched_authors=[author],source=source,
                provider='Stored catalog',
                provenance='catalog',note='Previously stored catalog description.')


def synopsis_evidence(evidence_data, research_books):
    """Let researched reads/saves supply comparison evidence without catalog writes."""
    from .arrival_preferences import features
    _, identity, metadata, _, _, catalogs, _, _, authors=evidence_data
    exact={b.id:(b.title,authors[b.author_id].name) for b in catalogs if b.author_id in authors}
    enriched=dict(metadata)
    for book in research_books:
        if not isinstance(book,dict) or exact.get(book.get('catalog_id'))!=(book.get('title'),book.get('author')):
            continue
        if book.get('status') not in ('synopsis','brief','reviewed') or not safe_source(book.get('source')):
            continue
        key=identity(book['title'],book['author'])
        text=plain_description(book.get('description') or book.get('story'))
        if key in enriched and len(text)>len(enriched[key]['description']):
            item={**enriched[key],'description':text}
            item['tokens'],item['usable']=features({**item,'title':''}, item['stopwords'])
            enriched[key]=item
    return (*evidence_data[:2],enriched,*evidence_data[3:])

def research_author(session, queue, author, root, *, live=False, token='', factory=lookup_factory):
    """Queue is supplied by the actual ebook API. Persist research separately."""
    selected=[r for r in queue if r.get('author','').casefold().strip()==author.casefold().strip() and r.get('format','ebook')=='ebook']
    if not selected: raise ValueError('No current ebook recommendations for this author.')
    author=selected[0]['author']
    with _LOCK:
        return _research(session,selected,author,Path(root),live,token,factory)

def _research(session,selected,author,root,live,token,factory):
    path=store_path(root,author); previous=read_json(path,{})
    stored={b['catalog_id']:b for b in previous.get('books',[]) if isinstance(b,dict) and 'catalog_id' in b}
    # Reuse an existing reviewed artifact only against its exact catalog identity.
    reviewed={}; review_groups={}
    for p in sorted((root/'author-review/reviews').glob('*.json')):
        review=read_json(p,{})
        if review.get('author','').casefold()!=author.casefold():continue
        review_groups={g['id']:g for g in review.get('groups',[]) if isinstance(g,dict) and 'id' in g}
        reviewed={b['catalog_id']:b for b in review.get('books',[]) if isinstance(b,dict) and 'catalog_id' in b}
        break
    catalog={b.id:(b,name) for b,name in session.query(AuthorCatalogBook,Author.name).join(Author)}
    identity_errors=[]; books=[]; pending=[]
    for row in selected:
        cid=row.get('catalog_book_id'); current=catalog.get(cid)
        if not current or current[0].title!=row['title'] or current[1].casefold()!=author.casefold():
            identity_errors.append(cid); continue
        old=stored.get(cid)
        if old and old.get('title')==row['title'] and old.get('author')==author and (not old.get('story') or safe_source(old.get('source'))):
            old=dict(old)
            local=catalog_synopsis(current[0],author)
            if local and quality(local)>quality(old):old.update(local,story=excerpt(local['description'],90))
            if needs_description(old):pending.append(old)
            books.append(old);continue
        b=dict(catalog_id=cid,title=row['title'],author=author,status='unresolved',story='',source=None,
               note='No accepted cached synopsis.',group=None,group_evidence=None,
               collection=possible_package(row['title']),matched_title=None,matched_authors=[])
        prior=reviewed.get(cid)
        if (prior and prior.get('title')==row['title'] and safe_source(prior.get('source')) and
                prior.get('story') and prior.get('research_status')!='unresolved'):
            b.update(status=prior.get('research_status') or 'reviewed',story=prior['story'],source=prior['source'],
                provider=prior.get('source_label') or 'Previously reviewed source',
                note='Reused from the existing author review; source identity was not rechecked on this request.')
            g=review_groups.get(prior.get('group_id'),{})
            if g.get('kind')=='candidate_series':
                b.update(group=g.get('title'),group_evidence='Candidate series from prior research')
        if current[0].series_name:
            b.update(group=current[0].series_name,group_evidence='Stored catalog series',position=current[0].series_position)
        local=catalog_synopsis(current[0],author)
        if local and quality(local)>quality(b):
            b.update(local,story=excerpt(local['description'],90))
        if needs_description(b):pending.append(b)
        books.append(b)
    # First replay raw cached providers. Fresh research only touches still-missing queued titles.
    cached=factory(root,author,False,token)
    provider_books=[dict(title=b.title,author=name,open_library_key=b.open_library_key,
                         isbn=b.isbn,google_books_id=b.google_books_id)
                    for cid,(b,name) in catalog.items() if cid in {row['catalog_id'] for row in books}]
    if hasattr(cached,'set_books'):cached.set_books(provider_books)
    cached.prepare([b['title'] for b in pending],author)
    def accept(b,result):
        # Never accept a result that fails title/author matching, including review-cache corruption.
        if not accepted(result,b['title'],author):
            if not b.get('story'):b['note']=result.get('note') or 'No matching title-and-author synopsis accepted.'
            return False
        if quality(result)<=quality(b):return False
        text=plain_description(result.get('description') or result.get('story'))
        b.update(status='synopsis' if len(text.split())>=50 else 'brief',story=excerpt(text,90),description=text,
                 source=result['source'],provider=result.get('provider','Google Books'),note=result.get('note',''),
                 provenance=result.get('provenance','cached'),
                 matched_title=result['matched_title'],matched_authors=result['matched_authors'],
                 language_status=result.get('language_status','unknown'),collection=b['collection'] or bool(result.get('compilation')))
        if not b.get('group') and result.get('series_name') and not b['collection']:
            b.update(group=result['series_name'],position=result.get('series_position'),group_evidence='Candidate series from provider metadata')
        return bool(b['story'])
    for b in pending:accept(b,cached.lookup(b['title'],author))
    fresh=None
    if live:
        # Rotate attempted gaps so a difficult first title cannot starve the queue.
        fresh=factory(root,author,True,token)
        if hasattr(fresh,'set_books'):fresh.set_books(provider_books)
        missing=sorted([b for b in books if needs_description(b)],
                       key=lambda b:b.get('lookup_attempted_at',''))[:5]
        fresh.prepare([b['title'] for b in missing],author)
        for b in missing:
            accept(b,fresh.lookup(b['title'],author))
            b['lookup_attempted_at']=datetime.now(timezone.utc).isoformat()
    evidence_data=synopsis_evidence(build_data(session),[*stored.values(),*books])
    _,identity,metadata,reads,*_=evidence_data
    curated={title_key(title):entry for entry in load_profiles(session).get(author.casefold(),[])
             for title in entry['titles']}
    for b in books:
        b['work_key']=list(identity(b['title'],author))
        entry=curated.get(title_key(b['title']))
        if entry and entry.get('series_name')==b.get('group'):
            b['group_summary']=entry.get('series_summary')
            b['group_note']=entry.get('series_note')
    akey=identity(selected[0]['title'],author)[1]
    completed=sorted(metadata[k]['title'] for k in reads if k[1]==akey and k in metadata)
    saved=sorted({r.title for r in session.query(Recommendation).filter_by(format='ebook',thumbs_up=True)
                  if identity(r.title,r.author)[1]==akey and not(r.thumbs_down or r.already_read or r.duplicate or r.non_english)})
    from .read_support import attach_synopsis_recommendations
    attach_synopsis_recommendations(session,books,evidence_data=evidence_data)
    result=dict(author=author,books=books,context=dict(completed=completed,saved=saved),
                counts=dict(Counter(b['status'] for b in books)),identity_errors=identity_errors,
                live_calls=fresh.calls if fresh else 0,stop_reason=fresh.stop_reason if fresh else None,
                providers=getattr(fresh or cached,'diagnostics',{}),
                remaining=sum(needs_description(b) for b in books),
                lookup_limits=dict(titles=5,requests=15),
                checked_at=datetime.now(timezone.utc).isoformat(),
                mode='Source-linked synopses with completed and saved book comparisons.')
    path.parent.mkdir(parents=True,exist_ok=True)
    archive={**stored, **{b['catalog_id']:b for b in books}}
    persisted={**result,'books':list(archive.values())}
    temp=path.with_suffix('.tmp');temp.write_text(json.dumps(persisted,ensure_ascii=False,indent=2)+'\n');temp.replace(path)
    return result

def attach_saved_research(session, by_author, root):
    """Researched descriptions follow saved books; recheck current catalog identity."""
    catalog={b.id:(b.title,name) for b,name in session.query(AuthorCatalogBook,Author.name).join(Author)}
    for author, books in by_author.items():
        data=read_json(store_path(root,author),{})
        valid={b['title']:b for b in data.get('books',[]) if b.get('story') and
               catalog.get(b.get('catalog_id'))==(b.get('title'),author) and safe_source(b.get('source'))}
        for book in books:
            if book['title'] in valid:book['research']=valid[book['title']]


def cached_queue_research(session, queue, root, *, evidence_data=None):
    """Restore disk research against the current queue without provider calls or writes."""
    by_author = {}
    for row in queue:
        by_author.setdefault(row['author'], []).append(row)
    restored = {}
    archived_books=[]
    for author, rows in by_author.items():
        data = read_json(store_path(root, author), {})
        archived_books.extend(data.get('books',[]))
        identities = {(r.get('catalog_book_id'), r['title'], author) for r in rows}
        books = [b for b in data.get('books', []) if isinstance(b, dict) and
                 (b.get('catalog_id'), b.get('title'), b.get('author')) in identities and
                 (not b.get('story') or safe_source(b.get('source')))]
        if books:
            restored[author] = {**data, 'books': books, 'live_calls': 0, 'stop_reason': None}
    if restored:
        evidence_data=evidence_data if evidence_data is not None else build_data(session)
        evidence_data=synopsis_evidence(evidence_data,archived_books)
        _, identity, metadata, reads, *_ = evidence_data
        from .read_support import attach_synopsis_recommendations
        saved_rows = session.query(Recommendation).filter_by(format='ebook', thumbs_up=True).all()
        for author, data in restored.items():
            attach_synopsis_recommendations(session,data['books'],evidence_data=evidence_data)
            data['remaining']=sum(needs_description(b) for b in data['books'])
            by_id={b['catalog_id']:b for b in data['books']}
            for row in by_author[author]:
                info=by_id.get(row.get('catalog_book_id'))
                if info:
                    row['research']=info
                    row.setdefault('catalog_read_support',row.get('read_support',{'supported':False,'reason':''}))
                    row['read_support']=(info['recommendation'] if info.get('recommendation',{}).get('supported')
                                         else row['catalog_read_support'])
            akey = identity('', author)[1]
            data['context'] = dict(
                completed=sorted(metadata[k]['title'] for k in reads if k[1] == akey and k in metadata),
                saved=sorted({r.title for r in saved_rows if identity(r.title, r.author)[1] == akey and
                              not (r.thumbs_down or r.already_read or r.duplicate or r.non_english)}))
    return restored
