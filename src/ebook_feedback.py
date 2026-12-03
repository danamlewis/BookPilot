"""Small, explainable ebook score adjustments from local selection feedback."""
from .arrival_preferences import build_arrival_preferences


def apply_ebook_feedback(profile, item, baseline):
    """Reuse arrivals evidence without counting reading-history bonuses twice.

    Feedback changes scores only: it never excludes a book or reclassifies a
    product, language, author, or edition. Half strength and an eight-point cap
    keep this first extension subordinate to the existing catalog score.
    """
    result = dict(baseline)
    result['baseline_match_score'] = baseline['match_score']
    if baseline['content_type'] != 'trade_book':
        return result
    evidence = profile.assess(item, baseline['match_score'], familiar=True)
    adjustment = max(-8.0, min(8.0, 0.5 * (
        evidence['selection_bonus'] + evidence['series_bonus'] - evidence['pass_penalty'])))
    score = round(max(0.0, min(100.0, baseline['match_score'] + adjustment)), 2)
    result['feedback'] = {
        'adjustment': round(score - baseline['match_score'], 2),
        'selection_bonus': round(0.5 * evidence['selection_bonus'], 2),
        'pass_penalty': round(0.5 * evidence['pass_penalty'], 2),
        'series_bonus': round(0.5 * evidence['series_bonus'], 2),
        'positive_matches': evidence['positive_matches'],
        'pass_matches': evidence['pass_matches'],
    }
    result.update(match_score=score, similarity_score=score / 100.0)
    tier, label = ('strong', 'Strong match') if score >= 62 else (
        ('possible', 'Possible match') if score >= 38 else ('low', 'Low confidence'))
    result.update(interest_tier=tier, interest_label=label)
    reasons = [baseline['score_reason']]
    if evidence['selection_bonus']:
        examples = ', '.join(m['title'] for m in evidence['positive_matches'][:2])
        reasons.append(f'similar to books you saved, held, or borrowed: {examples}')
    if evidence['pass_penalty']:
        examples = ', '.join(m['title'] for m in evidence['pass_matches'][:2])
        reasons.append(f'resembles several books you passed: {examples}')
    if evidence['series_bonus']:
        reasons.append('same series as a previous read or selection')
    result['score_reason'] = '; '.join(reasons)
    return result


def build_ebook_feedback(session):
    """Share work-deduped signals and technical-rejection safeguards with arrivals."""
    return build_arrival_preferences(session)
