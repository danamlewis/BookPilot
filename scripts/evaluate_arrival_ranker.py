#!/usr/bin/env python3
"""Tune on other authors, then independently test frozen new-author arrivals."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))

from sqlalchemy import create_engine
from sqlalchemy.orm import Session
from src.ranking_benchmark import tune, test_holdout, nested_arrival_validation, prospective_predictions, evaluate_prospective


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db',type=Path,default=ROOT/'data/bookpilot.db')
    parser.add_argument('--stage',choices=('tune','test','nested','prospective','prospective-test'),required=True)
    parser.add_argument('--selection',type=Path,help='Development JSON required for --stage test.')
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    if not args.db.is_file():
        parser.error('Database not found.')
    if args.stage in ('test','prospective','prospective-test') and not args.selection:
        parser.error('This stage requires --selection from a previous selection run.')
    if args.stage=='prospective' and args.output.exists():
        parser.error('Prospective predictions must be preserved. Choose a new output path.')
    engine=create_engine(f'sqlite:///file:{args.db.resolve().as_posix()}?mode=ro&uri=true')
    try:
        with Session(engine) as session:
            if args.stage=='tune':
                result=tune(session)
            elif args.stage=='nested':
                result=nested_arrival_validation(session)
            elif args.stage=='prospective':
                result=prospective_predictions(session,json.loads(args.selection.read_text()))
            elif args.stage=='prospective-test':
                result=evaluate_prospective(session,json.loads(args.selection.read_text()))
            else:
                result=test_holdout(session,json.loads(args.selection.read_text()))
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(result,indent=2)+'\n')
        print(json.dumps({k:v for k,v in result.items() if k not in ('runs','predictions')},indent=2))
    finally:
        engine.dispose()


if __name__=='__main__':
    main()
