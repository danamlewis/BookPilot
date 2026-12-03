"""Local statistical title-language checks; no titles leave the computer."""
from functools import lru_cache
import re


@lru_cache(maxsize=1)
def _detector():
    from lingua import Language, LanguageDetectorBuilder
    names = ('ENGLISH FRENCH SPANISH PORTUGUESE ITALIAN GERMAN DUTCH POLISH ROMANIAN '
             'CZECH SLOVAK SWEDISH DANISH BOKMAL FINNISH TURKISH HUNGARIAN VIETNAMESE INDONESIAN')
    return LanguageDetectorBuilder.from_languages(*(getattr(Language, n) for n in names.split())).build()


@lru_cache(maxsize=12000)
def title_language_prediction(title):
    # Remove edition packaging before evaluating the actual title.
    text = re.sub(r'\([^)]*\b(?:edition|unabridged|paperback|hardcover)\b[^)]*\)', '', title, flags=re.I)
    words = re.findall(r"[^\W\d_]+", text, re.UNICODE)
    if len(words) < 2:
        return 'unknown', 'Title is too short to establish language reliably'
    scores = _detector().compute_language_confidence_values(text)
    if not scores:
        return 'uncertain', 'Title language could not be established'
    best, second = scores[:2]
    margin = best.value - second.value
    name = best.language.name.title()
    # Scores measure relative model support, not probabilities of correctness.
    reason = f'Title text model: {name} (support {best.value:.2f}, margin {margin:.2f})'
    if best.language.name == 'ENGLISH' and best.value >= .30 and margin >= .10:
        return 'english', reason
    # Calibrated against the user's review: 27 rejected titles, no kept
    # titles or imported-history entries matched this two-word threshold.
    # Edition conflicts and explicit English overrides are handled upstream.
    if best.language.name != 'ENGLISH' and best.value >= .65 and margin >= .30:
        return 'foreign', reason
    return 'unknown', reason
