#!/usr/bin/env python3
"""Evaluate cached arrival preferences without changing history or decisions."""
import argparse
import json
from pathlib import Path
import sys
from sqlalchemy import create_engine
from sqlalchemy.orm import Session
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from src.arrival_preferences import evaluate_arrival_preferences

if __name__ == '__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db',type=Path,default=ROOT/'data/bookpilot.db')
    args=parser.parse_args()
    if not args.db.is_file():parser.error('BookPilot database not found.')
    engine=create_engine(f'sqlite:///file:{args.db.resolve().as_posix()}?mode=ro&uri=true')
    with Session(engine) as session:print(json.dumps(evaluate_arrival_preferences(session),indent=2))
    engine.dispose()
