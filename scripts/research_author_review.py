#!/usr/bin/env python3
"""Generate a non-LLM author review using only their visible ebook queue."""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import urllib.request
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from src.author_research import GoogleSynopsisLookup, CombinedSynopsisLookup, build_review
from src.local_env import load_local_env
from src.hardcover_research import HardcoverSynopsisLookup
ROOT=Path(__file__).resolve().parents[1]


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--author',required=True)
    parser.add_argument('--provider',choices=['googlebooks','hardcover','combined'],default='googlebooks')
    parser.add_argument('--queue',type=Path,help='Saved ebook API response or its recommendation array; otherwise read the live local endpoint.')
    parser.add_argument('--bookpilot',default='http://127.0.0.1:5000')
    parser.add_argument('--offline',action='store_true',help='Evaluate existing provider responses without fresh network calls.')
    parser.add_argument('--max-new-lookups',type=int,default=10)
    parser.add_argument('--output',type=Path)
    parser.add_argument('--probe-response',type=Path,help='Record an earlier failed live Google Books probe and avoid retrying its quota/auth error.')
    args=parser.parse_args()
    if not 0 <= args.max_new_lookups <= 25: parser.error('Use 0–25 fresh lookups per run.')
    load_local_env(ROOT/'.env.local')
    if args.queue:data=json.loads(args.queue.read_text())
    else:
        with urllib.request.urlopen(args.bookpilot+'/api/recommendations/ebook',timeout=60) as response:data=json.load(response)
    queue=data.get('recommendations',[]) if isinstance(data,dict) else data
    if not isinstance(queue,list):parser.error('The ebook queue must be a recommendation array.')
    slug=re.sub(r'[^a-z0-9]+','-',args.author.casefold()).strip('-')
    output=args.output or ROOT/'author-review/reviews'/f'{slug}.json'
    if args.provider == 'combined':
        lookup=CombinedSynopsisLookup(
            GoogleSynopsisLookup(ROOT/'data/cache/author-research/googlebooks',
                legacy_cache=ROOT/'data/cache/googlebooks',author=args.author,offline=True,max_calls=0),
            HardcoverSynopsisLookup(ROOT/'data/cache/author-research/hardcover',
                token=os.environ.get('HARDCOVER_API_TOKEN',''),offline=args.offline,max_calls=args.max_new_lookups))
    elif args.provider == 'hardcover':
        lookup=HardcoverSynopsisLookup(ROOT/'data/cache/author-research/hardcover',
            token=os.environ.get('HARDCOVER_API_TOKEN',''),offline=args.offline,max_calls=args.max_new_lookups)
    else:
        lookup=GoogleSynopsisLookup(ROOT/'data/cache/author-research/googlebooks',
            legacy_cache=ROOT/'data/cache/googlebooks',author=args.author,offline=args.offline,
            max_calls=args.max_new_lookups,api_key=os.environ.get('GOOGLE_BOOKS_API_KEY') or os.environ.get('GOOGLE_API_KEY'))
    probe = None
    if args.probe_response and args.provider != 'googlebooks':parser.error('--probe-response is only supported for Google Books.')
    if args.probe_response:
        probe = json.loads(args.probe_response.read_text()).get('error', {})
        if probe.get('code') in (429,401,403):
            lookup.stop_reason = f"Earlier live Google Books probe returned HTTP {probe['code']}; uncached lookups skipped."
    review=build_review(queue,args.author,lookup)
    if probe:
        review['research']['prior_live_probe']={'status':probe.get('code'),'message':probe.get('message')}
        review['review_note'] += f" Earlier live probe: HTTP {probe.get('code')}."
    if not review['books']:parser.error('No current ebook recommendations match that author.')
    output.parent.mkdir(parents=True,exist_ok=True);output.write_text(json.dumps(review,ensure_ascii=False,indent=2)+'\n')
    audit=ROOT/'outputs/author-research'/f'{slug}-audit.json';audit.parent.mkdir(parents=True,exist_ok=True)
    audit.write_text(json.dumps(review['research'],ensure_ascii=False,indent=2)+'\n')
    print(review['review_note']);print('Review:',output);print('Audit:',audit)
    if lookup.stop_reason:print(lookup.stop_reason)


if __name__=='__main__':main()
