"""Explainable multiword language evidence for short catalog titles."""
import re
import unicodedata

# Function words alone are ambiguous in English; require content vocabulary too.
VOCABULARY = {
 'French': ('le la les un une des du de et au aux nos sous meme dans en avec pour sans', 'vie vies ciel secret secrets amour fille filles dame montagne feu promesse appel serment coeur bonheur jours espace destin bascule archanges diable cavalier orage norvegienne assassiner revanche gentils fiancees'),
 'Spanish': ('el la los las un una de del y en por para su sus', 'dia mas final amanecer verdad desafio imperio precio gracia mujeres vida pasado nubes voces corazon profesor simbolo perdido libro libros edicion'),
 'Portuguese': ('o os a as um uma de do da dos das depois e em para', 'viver ti codigo competencias simbolo perdido vida vidas'),
 'German': ('der die das ein eine des dem den und uber aus in', 'lange langer weg reihe haff flucht ostpreussen tagebuch gluck liebe leben'),
 'Italian': ('il lo la i le gli un una di del della che in e', 'cinque persone incontri cielo vita amore promessa strada'),
 'Dutch': ('de het een van voor en in', 'vlam hoop vrouw trouw jezelf leven liefde'),
 'Polish': ('w z i na do sie', 'piec osob ktore spotykamy niebie ksiazki wybrane bezpieczna przystan'),
 'Romanian': ('un o de la si in', 'alt inceput viata iubire'),
 'Hebrew transliteration': ('ha be ba le el shel al ve mi', 'derekh osher tahpukhot lev darkah shelah ahavah ir aheret sheloshah shavuot pariz kolo nashim hayav nitshonah kaitin bern'),
}
ENGLISH = set('the and of to for with on my your our from at by when how what we all life heart home story house wife book novel edition guide women days love secrets secret'.split())


def assess_title_words(title, *, allow_english_framing=False):
    text = unicodedata.normalize('NFKD', title or '').casefold()
    text = ''.join(c for c in text if not unicodedata.combining(c))
    words = set(re.findall(r'[a-z]+', text))
    # English framing can legitimately contain foreign names or quoted phrases.
    if not allow_english_framing and len(words & ENGLISH) >= 2:
        return None
    # Foreign spelling of this role is diagnostic even beside a proper name.
    if re.match(r"^[Pp]rofesor\s+[A-Z]", title or ""):
        return "Foreign title role: profesor (English: professor)"
    for language, (function, content) in VOCABULARY.items():
        content_matches = words & (set(content.split()) - ENGLISH)
        matches = words & (set(function.split()) | set(content.split()))
        if content_matches and len(matches) >= 2 and len(matches) >= len(words)*0.45:
            return f'{language} title words: '+', '.join(sorted(matches))
    # Scholarly Hebrew transliteration uses diagnostic letters plus grammatical prefixes.
    if re.search(r'[ḥḳṭṿṣẓʻʾ]', (title or '').casefold()) and words & set('ha be ba le el shel darkah ahavah tahpukhot kolo shavuot'.split()):
        return 'Hebrew transliteration letters and title grammar'
    return None
