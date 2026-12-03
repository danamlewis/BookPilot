#!/usr/bin/env python3
"""
Detect children's/junior fiction books in recommendations.

Detects books that are:
- Junior fiction
- Children's books
- Young adult (if desired)
- Books with age ranges in title/description
"""

import sys
import re
from pathlib import Path
from collections import defaultdict
from typing import List, Dict, Tuple, Optional

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.models import init_db, get_session, AuthorCatalogBook, Author, Recommendation
from sqlalchemy import func
from sqlalchemy.orm import object_session
from src.audience_preferences import load_policy


def _audience_book(book, author_name=""):
    return {"id": book.id, "author_id": book.author_id, "author": author_name,
            "title": book.title, "series_name": book.series_name,
            "categories": book.categories, "description": book.description}


def is_childrens_book(book: AuthorCatalogBook) -> Tuple[bool, List[str]]:
    """Compatibility wrapper: juvenile only; YA and conflicts require review."""
    from src.audience import detect_book_audience
    author_name = book.author.name if book.author else ""
    session = object_session(book)
    references = load_policy(session).get('references') if session else None
    result = detect_book_audience(_audience_book(book, author_name), references)
    return result["audience"] == "juvenile", [e["reason"] for e in result["evidence"]]


def analyze_author_childrens_books(author: Author, session) -> Dict:
    """
    Analyze an author's catalog books for children's books.
    Only checks catalog books that would become recommendations (same filtering logic).
    """
    # Get catalog books that would become recommendations
    # Filter: is_read=False, not non-English (same as recommendation system)
    from src.deduplication.language_detection import is_english_title
    
    catalog_books = session.query(AuthorCatalogBook).filter_by(author_id=author.id).all()
    from src.audience import detect_catalog_audiences
    audience_rows, _ = detect_catalog_audiences([
        _audience_book(book, author.name) for book in catalog_books
    ], load_policy(session).get('references'))
    audiences = {row["id"]: row for row in audience_rows}
    
    # Filter out non-English books (same as recommendation system)
    eligible_books = [b for b in catalog_books if not b.is_read and is_english_title(b.title, b.isbn, b.open_library_key)]
    
    if not eligible_books:
        return {
            'author': author,
            'total_books': 0,
            'childrens_books': [],
            'matches': []
        }
    
    # Check each catalog book
    childrens_books = []
    for book in eligible_books:
        result = audiences[book.id]
        reasons = [e["reason"] for e in result["evidence"]]

        if result["audience"] == "juvenile":
            childrens_books.append({
                'catalog_book': book,
                'reasons': reasons
            })
    
    return {
        'author': author,
        'total_books': len(eligible_books),
        'childrens_books': childrens_books,
        'matches': childrens_books
    }


def scan_all_authors(min_books: int = 1, limit: Optional[int] = None) -> List[Dict]:
    """
    Scan all authors for children's books in their catalog.
    """
    db_path = Path(__file__).parent.parent / 'data' / 'bookpilot.db'
    engine = init_db(str(db_path))
    session = get_session(engine)
    
    # Get authors with at least min_books eligible catalog books
    # (same filtering as recommendations: is_read=False, not non-English)
    from src.deduplication.language_detection import is_english_title
    
    prolific_query = session.query(
        Author.id,
        Author.name,
        func.count(AuthorCatalogBook.id).label('catalog_count')
    ).join(
        AuthorCatalogBook, Author.id == AuthorCatalogBook.author_id
    ).filter(
        AuthorCatalogBook.is_read == False
    ).group_by(
        Author.id, Author.name
    ).having(
        func.count(AuthorCatalogBook.id) >= min_books
    ).order_by(
        func.count(AuthorCatalogBook.id).desc()
    )
    
    if limit:
        prolific_query = prolific_query.limit(limit)
    
    prolific_authors = prolific_query.all()
    
    results = []
    for author_id, author_name, catalog_count in prolific_authors:
        author = session.query(Author).filter_by(id=author_id).first()
        if author:
            result = analyze_author_childrens_books(author, session)
            if result['childrens_books']:  # Only include if there are children's books
                results.append(result)
    
    session.close()
    return results


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(
        description='Detect children\'s/junior fiction books in recommendations'
    )
    parser.add_argument('--min-books', type=int, default=1,
                       help='Minimum number of recommendations (default: 1, all authors)')
    parser.add_argument('--limit', type=int,
                       help='Limit number of authors to process')
    parser.add_argument('--author', type=str,
                       help='Check specific author by name')
    
    args = parser.parse_args()
    
    db_path = Path(__file__).parent.parent / 'data' / 'bookpilot.db'
    engine = init_db(str(db_path))
    session = get_session(engine)
    
    print("="*80)
    print("JUVENILE BOOK DETECTION (YA excluded; use audit_catalog_audiences.py for full evidence)")
    print("="*80)
    print()
    
    if args.author:
        # Check specific author
        author = session.query(Author).filter(
            Author.name.ilike(f'%{args.author}%')
        ).first()
        
        if not author:
            print(f"Author '{args.author}' not found.")
            session.close()
            sys.exit(1)
        
        result = analyze_author_childrens_books(author, session)
        results = [result]
    else:
        # Scan all authors
        results = scan_all_authors(min_books=args.min_books, limit=args.limit)
    
    # Print results
    total_childrens = 0
    
    for result in results:
        author = result['author']
        childrens_books = result['childrens_books']
        
        if not childrens_books:
            continue
        
        print("="*80)
        print(f"AUTHOR: {author.name} (ID: {author.id})")
        print(f"Total eligible catalog books: {result['total_books']}")
        print(f"Children's books found: {len(childrens_books)}")
        print("="*80)
        print()
        
        for i, book_info in enumerate(childrens_books, 1):
            book = book_info['catalog_book']
            reasons = book_info['reasons']
            
            print(f"{i}. {book.title}")
            if book.isbn:
                print(f"   ISBN: {book.isbn}")
            if book.categories:
                print(f"   Categories: {book.categories}")
            print(f"   Reasons: {', '.join(reasons)}")
            print()
        
        total_childrens += len(childrens_books)
    
    print("="*80)
    print("SUMMARY")
    print("="*80)
    print(f"Authors analyzed: {len(results)}")
    print(f"Total children's books found: {total_childrens}")
    
    session.close()
