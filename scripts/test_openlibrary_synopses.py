#!/usr/bin/env python3
"""Fill only missing review synopses using existing Open Library work IDs/ISBNs."""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import time
import requests
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from src.author_research import author_matches, plain_description, excerpt, title_key
from src.api.openlibrary import OpenLibraryClient
ROOT=Path(__file__).resolve().parents[1]

class Lookup:
    def __init__(self,max_calls=50):
        self.calls=0;self.hits=0;self.stop=None;self.max_calls=max_calls
        self.cache=ROOT/'data/cache/author-research/openlibrary';self.cache.mkdir(parents=True,exist_ok=True)
        self.legacy=OpenLibraryClient(cache_ttl_seconds=None,cleanup_stale_cache=False)
    def get(self,key):
        if not re.fullmatch(r'/(?:works/OL\d+W|authors/OL\d+A|isbn/[0-9Xx]{10,13})',key or ''):return None
        path=self.cache/(sha256(key.encode()).hexdigest()+'.json')
        for p in [path,self.legacy._get_cache_path(key+'.json_')]:
            if p.exists():
                try:
                    value=json.loads(p.read_text())
                    if isinstance(value,dict):self.hits+=1;return value
                except (ValueError,OSError):pass
        if self.stop or self.calls>=self.max_calls:return None
        if self.calls:time.sleep(2)
        self.calls+=1
        try:
            response=requests.get('https://openlibrary.org'+key+'.json',headers={'User-Agent':'BookPilot personal author synopsis pilot'},timeout=15)
            if response.status_code in (429,401,403):self.stop=f'HTTP {response.status_code}; live requests stopped.';return None
            if response.status_code==404:path.write_text('{}');return {}
            if response.status_code!=200:self.stop=f'HTTP {response.status_code}; live requests stopped.';return None
            data=response.json()
            if not isinstance(data,dict):self.stop='Unexpected response; live requests stopped.';return None
            path.write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n');return data
        except (requests.RequestException,ValueError,OSError):self.stop='Lookup failed; live requests stopped.';return None
    def accept(self,data,title,author,inherited_authors=None):
        if not data:return None,'No record returned.'
        if title_key(data.get('title'))!=title_key(title):return None,'Title mismatch; synopsis not accepted.'
        names=[]
        for ref in data.get('authors') or inherited_authors or []:
            ref=ref.get('author',ref) if isinstance(ref,dict) else {}
            person=self.get(ref.get('key')) if isinstance(ref,dict) else None
            if person and person.get('name'):names.append(person['name'])
            if author_matches(names,author):break
        if not author_matches(names,author):return None,'Author could not be verified; synopsis not accepted.'
        languages=[x.get('key') for x in data.get('languages',[]) if isinstance(x,dict)]
        if languages and '/languages/eng' not in languages:return None,'Record is marked non-English; synopsis not accepted.'
        desc=data.get('description')
        if isinstance(desc,dict):desc=desc.get('value')
        text=plain_description(desc) if isinstance(desc,str) else ''
        if not text:return None,'Matching record has no description.'
        words=set(re.findall(r'\b[a-z]+\b',text.casefold()))
        # Some Dutch work records omit language metadata; do not publish these as English synopses.
        dutch=words & {'een','het','haar','zijn','heeft','wordt','binnen','jonge','gemeenschap','verlangen','vrouw'}
        english=words & {'the','and','her','his','with','from','she','he','their'}
        if len(dutch)>=3 and len(english)<2:
            return None,'Description is in Dutch; no English synopsis accepted.'
        return {'description':text,'story':excerpt(text),'matched_title':data['title'],'matched_authors':names,
                'source':'https://openlibrary.org'+data.get('key',''),'language_status':'english' if languages else 'unknown',
                'status':'synopsis' if len(text.split())>=50 else 'brief'},None

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('review',type=Path)
    parser.add_argument('--apply',action='store_true');parser.add_argument('--max-calls',type=int,default=50)
    args=parser.parse_args()
    if not 0<=args.max_calls<=50:parser.error('Use 0–50 requests for this bounded test.')
    review=json.loads(args.review.read_text());lookup=Lookup(args.max_calls);audit=[];updates={}
    with sqlite3.connect((ROOT/'data/bookpilot.db').as_uri()+'?mode=ro',uri=True) as db:
        db.row_factory=sqlite3.Row
        for book in review['books']:
            if book.get('research_status')!='unresolved':continue
            row=db.execute('select b.*,a.name as author from author_catalog_books b join authors a on a.id=b.author_id where b.id=?',(book['catalog_id'],)).fetchone()
            if not row or row['author'].casefold()!=review['author'].casefold() or row['title']!=book['title']:raise ValueError('Catalog identity changed')
            work=lookup.get(row['open_library_key'])
            result,note=lookup.accept(work,book['title'],review['author'])
            if not result and row['isbn'] and not lookup.stop:
                edition=lookup.get('/isbn/'+row['isbn'])
                result,edition_note=lookup.accept(edition,book['title'],review['author'],(work or {}).get('authors'))
                note=(note or '')+' ISBN: '+(edition_note or '')
            entry={'catalog_id':book['catalog_id'],'title':book['title'],'work_key':row['open_library_key'],'isbn':row['isbn'],
                   **(result or {'status':'unresolved','note':note or lookup.stop})}
            audit.append(entry)
            if result:updates[book['catalog_id']]=result
            print(book['title']+': '+entry['status'],flush=True)
    summary={'author':review['author'],'date':datetime.now(timezone.utc).isoformat(),'gap_titles':len(audit),
             'added_substantial':sum(r['status']=='synopsis' for r in updates.values()),
             'added_brief':sum(r['status']=='brief' for r in updates.values()),'remaining_unresolved':len(audit)-len(updates),
             'live_calls':lookup.calls,'cache_hits':lookup.hits,'stop_reason':lookup.stop,'books':audit}
    out=ROOT/'outputs/author-research'/f'{args.review.stem}-openlibrary-audit.json';out.write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    if args.apply:
        shutil.copy2(args.review,ROOT/'outputs/author-research'/f'{args.review.stem}-before-openlibrary.json')
        changed_groups=set()
        for book in review['books']:
            result=updates.get(book['catalog_id'])
            if result:
                book.update(story=result['story'],source=result['source'],source_label='Open Library',research_status=result['status'],
                            research_note='Only a short description was returned.' if result['status']=='brief' else '')
                changed_groups.add(book['group_id'])
        for group in review['groups']:
            if group['id'] not in changed_groups:continue
            members=[b for b in review['books'] if b['group_id']==group['id']]
            if group['kind']=='unidentified_work':group['story']=members[0]['story']
            else:
                group['story']=' '.join(f"{b.get('display_title',b['title'])}: {excerpt(b['story'],35)}" for b in members if b['research_status']!='unresolved')
                group['note']='Overview extracted from available book descriptions. Full series membership has not been checked.'
        review['research']['openlibrary_gap_test']={k:v for k,v in summary.items() if k!='books'}
        counts={s:sum(b['research_status']==s for b in review['books']) for s in ['synopsis','brief','unresolved']}
        prefix = 'Children’s and teen titles removed; ' if review.get('audience_filter') else ''
        review['review_note']=f"{prefix}{len(review['books'])} titles remain. Combined coverage: {counts['synopsis']} substantial synopses, {counts['brief']} brief descriptions, {counts['unresolved']} unresolved. Open Library filled {len(updates)} missing descriptions. Order uses existing ebook scores; series overviews use book excerpts."
        args.review.write_text(json.dumps(review,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in summary.items() if k!='books'}),flush=True)

if __name__=='__main__':main()
