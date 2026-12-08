#!/usr/bin/env python3
"""Compare experimental recent search with full discovery on database copies."""
import argparse
from collections import Counter
from contextlib import redirect_stdout
from datetime import datetime,timedelta
import io,json,sqlite3,sys,tempfile,time
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from src.api.openlibrary import OpenLibraryClient
from src.catalog import fetch_author_catalog
from src.models import Author,AuthorCatalogBook,init_db,get_session


class MeasuredClient(OpenLibraryClient):
    def __init__(self):
        # Cold HTTP caches make the comparison repeatable. No production cache writes.
        super().__init__(cache_enabled=False,rate_limit_delay=1.0)
        self.calls=[];self.listed=[];self.details={};self.progress_at=time.perf_counter()
    def _request(self,endpoint,params=None,fresh=False):
        started=time.perf_counter()
        try:return super()._request(endpoint,params,fresh)
        finally:
            self.calls.append({'endpoint':endpoint,'seconds':time.perf_counter()-started})
            if time.perf_counter()-self.progress_at>25:
                print(f'  {len(self.calls)} HTTP requests so far',file=sys.stderr,flush=True)
                self.progress_at=time.perf_counter()
    def get_author_works(self,*args,**kwargs):
        self.listed=super().get_author_works(*args,**kwargs);return self.listed
    def get_recent_author_works(self,*args,**kwargs):
        self.listed=super().get_recent_author_works(*args,**kwargs);return self.listed
    def get_work_details(self,key,**kwargs):
        result=super().get_work_details(key,**kwargs);self.details[key]=result;return result
    def metrics(self,elapsed):
        kinds=Counter('search' if c['endpoint']=='/search.json' else 'listing' if '/authors/' in c['endpoint'] else 'editions' if c['endpoint'].endswith('/editions.json') else 'details' for c in self.calls)
        return {'seconds':round(elapsed,3),'http_requests':len(self.calls),'request_types':dict(kinds),'listed_candidates':len(self.listed)}


def copy_db(source,destination):
    with sqlite3.connect(f'file:{source.resolve().as_posix()}?mode=ro',uri=True) as src:
        with sqlite3.connect(destination) as dst:src.backup(dst)


def run_arm(snapshot,path,name,mode):
    copy_db(snapshot,path);engine=init_db(str(path));session=get_session(engine)
    try:
        author=session.query(Author).filter_by(name=name).one()
        if author.skip_catalog or author.hidden:raise ValueError(f'{name} is opted out; benchmark will not fetch it.')
        def scan():
            author.last_catalog_check=datetime.utcnow()-timedelta(days=8);session.commit()
            client=MeasuredClient();started=time.perf_counter()
            with redirect_stdout(io.StringIO()):
                result=fetch_author_catalog(author,session,only_recent=True,recent_years=1,ol_client=client,discovery_mode=mode)
            if result.get('error') or result.get('skipped'):raise RuntimeError(str(result))
            metrics=client.metrics(time.perf_counter()-started)
            metrics.update(books_added=result['books_added'],books_updated=result['books_updated'],reused_decisions=result['work_inspections_reused'],discovery_used=result['discovery_used'],fallback_error=result['discovery_error'])
            return metrics,result,client
        first,result,client=scan()
        titles=[b['title'] for b in result['added_books']]
        details=client.details.copy();listed=client.listed.copy()
        warm,_,_=scan()
        return {'first':first,'warm':warm,'new_titles':titles,'listed':listed,'details':details}
    finally:session.close();engine.dispose()


def benchmark(db,output,names):
    report={'created_at':datetime.now().isoformat(),'cutoff_year':datetime.utcnow().year-1,
            'method':'Live sequential checks with the client HTTP cache disabled on independent copies of one database snapshot, then a warmed-decision check per arm. 1 second request pacing. Production database/cache unchanged.',
            'default_changed':False,'authors':[]}
    with tempfile.TemporaryDirectory(prefix='bookpilot-discovery-') as tmp:
        root=Path(tmp);snapshot=root/'snapshot.db';copy_db(db,snapshot)
        for n,name in enumerate(names):
            print(f'Comparing {name} ({n+1}/{len(names)})',flush=True)
            row={'author':name}
            try:
                arms={}
                for mode in ('full','search'):
                    print(f'  {mode}: initial + warm checks',flush=True)
                    arms[mode]=run_arm(snapshot,root/f'{n}-{mode}.db',name,mode)
                    print(f"  {mode}: {arms[mode]['first']['http_requests']} requests, {arms[mode]['first']['seconds']}s; warm {arms[mode]['warm']['http_requests']} requests",flush=True)
                full,search=arms['full'],arms['search']
                norm=lambda titles:{t.strip().casefold():t for t in titles}
                full_titles,search_titles=norm(full['new_titles']),norm(search['new_titles'])
                full_keys={w['key'] for w in full['listed']};search_keys={w['key'] for w in search['listed']}
                row.update(full={k:v for k,v in full.items() if k not in ('listed','details')},search={k:v for k,v in search.items() if k not in ('listed','details')},
                           missed_new_titles=[full_titles[t] for t in full_titles.keys()-search_titles.keys()],
                           extra_new_titles=[search_titles[t] for t in search_titles.keys()-full_titles.keys()],
                           search_only_work_ids=sorted(search_keys-full_keys),
                           detail_checks_omitted=[{'key':k,'title':d.get('title'),'first_publish_year':d.get('first_publish_year'),'first_publish_date':d.get('first_publish_date')}
                                                  for k,d in full['details'].items() if k not in search_keys])
            except Exception as exc:
                row['error']=str(exc);print(f'  Error: {exc}',flush=True)
            report['authors'].append(row)
            output.parent.mkdir(parents=True,exist_ok=True);output.write_text(json.dumps(report,indent=2,ensure_ascii=False))
    report['summary']=summarize_report(report)
    output.write_text(json.dumps(report,indent=2,ensure_ascii=False))
    print(json.dumps(report['summary'],indent=2))


def summarize_report(report):
    valid=[r for r in report['authors'] if 'error' not in r]
    summary={'completed_authors':len(valid),'failed_authors':len(report['authors'])-len(valid),
             'missed_new_titles':sum(len(r['missed_new_titles']) for r in valid)}
    for phase in ('first','warm'):
        metrics={mode:{field:round(sum(r[mode][phase][field] for r in valid),3)
                       for field in ('http_requests','seconds','books_added')}
                 for mode in ('full','search')}
        for field in ('http_requests','seconds'):
            baseline=metrics['full'][field]
            metrics[field+'_reduction_percent']=round(100*(1-metrics['search'][field]/baseline),2) if baseline else None
        summary[phase]=metrics
    return summary


def finalize_checkpoint(output,stopped=False):
    if not output.is_file():return
    report=json.loads(output.read_text())
    report['summary']=summarize_report(report)
    report['stopped_early']=stopped
    output.write_text(json.dumps(report,indent=2,ensure_ascii=False))
    print(json.dumps(report['summary'],indent=2))

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--db',type=Path,default=ROOT/'data/bookpilot.db')
    p.add_argument('--output',type=Path,default=ROOT/'outputs/catalog-discovery-benchmark.json')
    p.add_argument('--author',action='append',dest='authors',required=True,help='Author from the local catalog; repeat for each benchmark author.')
    args=p.parse_args()
    try:
        benchmark(args.db,args.output,args.authors)
    except KeyboardInterrupt:
        finalize_checkpoint(args.output,stopped=True)
        print('Stopped; completed comparisons saved. No further authors checked.')
