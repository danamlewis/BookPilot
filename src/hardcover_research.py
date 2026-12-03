"""Bounded Hardcover synopsis lookups for titles already in the ebook queue."""
from hashlib import sha256
from pathlib import Path
import json
import re
import time
import requests
from .api.hardcover import HardcoverClient
from .author_research import author_matches, display_title, excerpt, plain_description, title_key

QUERY = '''query QueuedSynopses($where: books_bool_exp!) {
  books(where: $where, limit: 100) {
    id title slug description canonical_id compilation users_count
    contributions { author { name } }
    english_editions: editions(where: {language_id: {_eq: 1}}, limit: 1) { id }
    known_language_editions: editions(where: {language_id: {_is_null: false}}, limit: 1) { language_id }
    book_series { position featured compilation series { id name slug description } }
  }
}'''


def lookup_title(title):
    # A parenthesized series label is not part of the novel title; retain numbered collections.
    if not isinstance(title,str):return ''
    return re.sub(r'\s+\([^0-9]*\)$', '', display_title(title)).strip()

def hardcover_title_key(title):
    return title_key(lookup_title(title))

def select_book(rows, title, author):
    matches = [b for b in rows if isinstance(b,dict) and isinstance(b.get('title'),str) and b['title'].strip()
               and isinstance(b.get('id'),int) and not isinstance(b.get('id'),bool) and b['id']>0
               and hardcover_title_key(b.get('title')) == hardcover_title_key(title)
               and isinstance(b.get('contributions'),list)
               and b.get('canonical_id') is None and (b.get('english_editions') or not b.get('known_language_editions'))
               and author_matches([c['author']['name'] for c in b.get('contributions',[]) if
                   isinstance(c,dict) and isinstance(c.get('author'),dict) and isinstance(c['author'].get('name'),str)], author)]
    return max(matches,key=lambda b:(len(plain_description(b.get('description'))),
                b.get('users_count') if isinstance(b.get('users_count'),(int,float)) else 0)) if matches else None


class HardcoverSynopsisLookup:
    provider = 'Hardcover'
    series_evidence = 'Hardcover book-series relationship'

    def __init__(self, cache_dir, *, token='', offline=False, max_calls=20, delay=2, request=None,
                 cache_ttl=30*86400, negative_ttl=86400):
        self.cache_dir=Path(cache_dir);self.cache_dir.mkdir(parents=True,exist_ok=True)
        self.token=token;self.offline=offline;self.max_calls=max_calls;self.delay=delay
        self.request=request or requests.post
        self.calls=0;self.cache_hits=0;self.stop_reason=None;self.results={}
        self.cache_ttl=cache_ttl;self.negative_ttl=negative_ttl
        if not token and not offline:self.stop_reason='Hardcover token is not configured; live lookups skipped.'

    def path(self,title,author):
        return self.cache_dir/(sha256(json.dumps([hardcover_title_key(title),author.casefold()]).encode()).hexdigest()+'.json')

    def prepare(self,titles,author):
        pending=[]
        for title in dict.fromkeys(titles):
            self.results.pop(hardcover_title_key(title), None)
            try:
                path=self.path(title,author)
                rows=json.loads(path.read_text())
                if not isinstance(rows,list):raise ValueError()
                best=select_book(rows,title,author)
                ttl=self.cache_ttl if best and plain_description(best.get('description')) else self.negative_ttl
                if not self.offline and time.time()-path.stat().st_mtime >= ttl:raise ValueError()
                self.results[hardcover_title_key(title)]=(rows,'cached');continue
            except (OSError,ValueError):pass
            pending.append(title)
        for offset in range(0,len(pending),5):
            if self.offline or self.stop_reason or self.calls >= self.max_calls:break
            batch=pending[offset:offset+5]
            variants=set()
            for title in batch:
                clean=lookup_title(title)
                variants.update([clean,clean[4:] if clean.lower().startswith('the ') else 'The '+clean])
                if not re.match(r'^(?:the|an?|a)\s',clean,flags=re.I):
                    variants.update(['A '+clean,'An '+clean])
            # Escape SQL LIKE metacharacters so queued titles cannot become wildcard searches.
            escaped=lambda t:t.replace('\\','\\\\').replace('%','\\%').replace('_','\\_')
            where={'canonical_id':{'_is_null':True},
                   'contributions':{'author':{'name':{'_ilike':escaped(author)}}},
                   '_or':[{'title':{'_ilike':escaped(t)}} for t in sorted(variants)]}
            if self.calls:time.sleep(self.delay)
            self.calls+=1
            try:
                response=self.request(HardcoverClient.ENDPOINT,
                    headers={'Authorization':self.token if self.token.lower().startswith('bearer ') else 'Bearer '+self.token,
                             'Content-Type':'application/json','User-Agent':'BookPilot local synopsis pilot'},
                    json={'query':QUERY,'variables':{'where':where}},timeout=30)
                if response.status_code in (401,403,429):
                    self.stop_reason=f'Hardcover returned HTTP {response.status_code}; live lookups stopped.';break
                if response.status_code != 200:
                    self.stop_reason=f'Hardcover returned HTTP {response.status_code}; live lookups stopped.';break
                payload=response.json()
                if not isinstance(payload,dict) or payload.get('errors') or not isinstance(payload.get('data'),dict) or not isinstance(payload['data'].get('books'),list):
                    self.stop_reason='Hardcover returned an error or unexpected data; live lookups stopped.';break
                rows=payload['data']['books']
                for title in batch:
                    candidates=[b for b in rows if isinstance(b,dict) and hardcover_title_key(b.get('title'))==hardcover_title_key(title)]
                    self.path(title,author).write_text(json.dumps(candidates,ensure_ascii=False,indent=2)+'\n')
                    self.results[hardcover_title_key(title)]=(candidates,'fresh')
            except (requests.RequestException,ValueError,OSError):
                self.stop_reason='Hardcover lookup failed; live lookups stopped.';break

    def lookup(self,title,author):
        rows,provenance=self.results.get(hardcover_title_key(title),([],None))
        best=select_book(rows,title,author)
        if not best:
            return {'status':'unresolved','provider':self.provider,'query':display_title(title),
                    'provenance':provenance or 'unresolved','note':self.stop_reason or
                    ('No matching title-and-author record, or only known non-English editions.' if provenance else
                     'No cached result; live lookups disabled or request budget reached.')}
        if provenance=='cached':self.cache_hits+=1
        text=plain_description(best.get('description'))
        memberships=[m for m in (best.get('book_series') or []) if isinstance(m,dict) and not m.get('compilation') and
                     isinstance(m.get('series'),dict) and m['series'].get('name')]
        featured=[m for m in memberships if m.get('featured')]
        candidates=featured or memberships
        unique={m['series']['id'] for m in candidates}
        membership=candidates[0] if len(unique)==1 and not best.get('compilation') else None
        position=membership.get('position') if membership else None
        if isinstance(position,(int,float)) and float(position).is_integer():position=int(position)
        series=membership['series'] if membership else {}
        return {'status':'synopsis' if len(text.split())>=50 else 'brief' if text else 'unresolved',
                'provider':self.provider,'query':display_title(title),'hardcover_book_id':best['id'],
                'matched_title':best['title'],'matched_authors':[c['author']['name'] for c in best['contributions'] if isinstance(c,dict) and isinstance(c.get('author'),dict) and isinstance(c['author'].get('name'),str)],
                'description':text,'story':excerpt(text),'provenance':provenance,
                'source':'https://hardcover.app/books/'+best['slug'] if isinstance(best.get('slug'),str) and best['slug'] else None,
                'series_name':series.get('name'),'series_position':position,
                'series_description':plain_description(series.get('description')),
                'series_source':'https://hardcover.app/series/'+series['slug'] if isinstance(series.get('slug'),str) and series['slug'] else None,
                'compilation':bool(best.get('compilation')),
                'language_status':'english' if best.get('english_editions') else 'unknown',
                'note':'Only a short description was returned.' if text and len(text.split())<50 else
                       'No synopsis was returned.' if not text else ''}
