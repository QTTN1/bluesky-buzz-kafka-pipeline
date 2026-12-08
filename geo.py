"""Find the place a post talks about (country and continent) with a small lookup table.

This is where the post is ABOUT, not where the author lives: Bluesky posts carry
no location. Names that are also everyday words (Turkey, Georgia, Jordan, Chad,
Polish ...) are left out on purpose, so some real mentions will be missed.
"""
import re

# country: (continent, [terms that point to it: country, nationality, major cities])
PLACES = {
    # North America
    "United States": ("North America", ["united states", "usa", "u.s.", "america", "americans", "american",
                                        "new york", "nyc", "los angeles", "california", "texas", "florida",
                                        "chicago", "washington dc", "washington d.c."]),
    "Canada": ("North America", ["canada", "canadian", "toronto", "vancouver", "montreal"]),
    "Mexico": ("North America", ["mexico", "mexican", "mexico city"]),
    # South America
    "Brazil": ("South America", ["brazil", "brazilian", "sao paulo", "são paulo", "rio de janeiro"]),
    "Argentina": ("South America", ["argentina", "argentinian", "buenos aires"]),
    "Colombia": ("South America", ["colombia", "colombian", "bogota", "bogotá"]),
    "Chile": ("South America", ["chile", "chilean", "santiago de chile"]),
    "Peru": ("South America", ["peru", "peruvian"]),
    # Europe
    "United Kingdom": ("Europe", ["uk", "united kingdom", "britain", "british", "england", "scotland",
                                  "scottish", "wales", "welsh", "london", "manchester"]),
    "France": ("Europe", ["france", "french", "paris"]),
    "Germany": ("Europe", ["germany", "german", "berlin", "munich"]),
    "Italy": ("Europe", ["italy", "italian", "milan", "milano", "rome"]),
    "Spain": ("Europe", ["spain", "spanish", "madrid", "barcelona"]),
    "Portugal": ("Europe", ["portugal", "portuguese", "lisbon"]),
    "Netherlands": ("Europe", ["netherlands", "dutch", "amsterdam"]),
    "Ireland": ("Europe", ["ireland", "irish", "dublin"]),
    "Sweden": ("Europe", ["sweden", "swedish", "stockholm"]),
    "Norway": ("Europe", ["norway", "norwegian", "oslo"]),
    "Denmark": ("Europe", ["denmark", "copenhagen"]),
    "Poland": ("Europe", ["poland", "warsaw"]),
    "Ukraine": ("Europe", ["ukraine", "ukrainian", "kyiv", "kiev"]),
    "Russia": ("Europe", ["russia", "russian", "moscow"]),
    "Greece": ("Europe", ["greece", "greek", "athens"]),
    "Switzerland": ("Europe", ["switzerland", "swiss", "zurich"]),
    "Belgium": ("Europe", ["belgium", "belgian", "brussels"]),
    "Austria": ("Europe", ["austria", "austrian", "vienna"]),
    # Asia
    "Japan": ("Asia", ["japan", "japanese", "tokyo", "osaka", "kyoto"]),
    "South Korea": ("Asia", ["south korea", "korea", "korean", "seoul"]),
    "North Korea": ("Asia", ["north korea", "pyongyang"]),
    "China": ("Asia", ["china", "chinese", "beijing", "shanghai", "hong kong"]),
    "India": ("Asia", ["india", "indian", "mumbai", "delhi", "bangalore"]),
    "Israel": ("Asia", ["israel", "israeli", "tel aviv"]),
    "Palestine": ("Asia", ["palestine", "palestinian", "gaza"]),
    "Iran": ("Asia", ["iran", "iranian", "tehran"]),
    "Iraq": ("Asia", ["iraq", "iraqi", "baghdad"]),
    "Syria": ("Asia", ["syria", "syrian", "damascus"]),
    "Afghanistan": ("Asia", ["afghanistan", "kabul"]),
    "Saudi Arabia": ("Asia", ["saudi arabia", "saudi", "riyadh"]),
    "United Arab Emirates": ("Asia", ["uae", "dubai", "abu dhabi"]),
    "Singapore": ("Asia", ["singapore"]),
    "Thailand": ("Asia", ["thailand", "thai", "bangkok"]),
    "Philippines": ("Asia", ["philippines", "filipino", "manila"]),
    "Indonesia": ("Asia", ["indonesia", "indonesian", "jakarta"]),
    "Vietnam": ("Asia", ["vietnam", "vietnamese", "hanoi"]),
    "Pakistan": ("Asia", ["pakistan", "pakistani", "karachi"]),
    "Taiwan": ("Asia", ["taiwan", "taiwanese", "taipei"]),
    "Malaysia": ("Asia", ["malaysia", "malaysian", "kuala lumpur"]),
    # Africa
    "Nigeria": ("Africa", ["nigeria", "nigerian", "lagos"]),
    "South Africa": ("Africa", ["south africa", "south african", "johannesburg", "cape town"]),
    "Kenya": ("Africa", ["kenya", "kenyan", "nairobi"]),
    "Egypt": ("Africa", ["egypt", "egyptian", "cairo"]),
    "Ghana": ("Africa", ["ghana", "ghanaian", "accra"]),
    "Ethiopia": ("Africa", ["ethiopia", "ethiopian", "addis ababa"]),
    "Morocco": ("Africa", ["morocco", "moroccan"]),
    "Sudan": ("Africa", ["sudan", "sudanese"]),
    # Oceania
    "Australia": ("Oceania", ["australia", "australian", "sydney", "melbourne"]),
    "New Zealand": ("Oceania", ["new zealand", "auckland"]),
}

# (latitude, longitude) of a rough centre point, used to place bubbles on the dashboard map
COORDS = {
    "United States": (39.8, -98.6), "Canada": (56.1, -106.3), "Mexico": (23.6, -102.5),
    "Brazil": (-14.2, -51.9), "Argentina": (-38.4, -63.6), "Colombia": (4.6, -74.1),
    "Chile": (-35.7, -71.5), "Peru": (-9.2, -75.0),
    "United Kingdom": (54.0, -2.5), "France": (46.2, 2.2), "Germany": (51.2, 10.5),
    "Italy": (41.9, 12.6), "Spain": (40.4, -3.7), "Portugal": (39.4, -8.2),
    "Netherlands": (52.1, 5.3), "Ireland": (53.4, -8.2), "Sweden": (60.1, 18.6),
    "Norway": (60.5, 8.5), "Denmark": (56.3, 9.5), "Poland": (51.9, 19.1),
    "Ukraine": (48.4, 31.2), "Russia": (61.5, 105.3), "Greece": (39.1, 21.8),
    "Switzerland": (46.8, 8.2), "Belgium": (50.5, 4.5), "Austria": (47.5, 14.6),
    "Japan": (36.2, 138.3), "South Korea": (35.9, 127.8), "North Korea": (40.3, 127.5),
    "China": (35.9, 104.2), "India": (20.6, 78.9), "Israel": (31.0, 34.9),
    "Palestine": (31.9, 35.2), "Iran": (32.4, 53.7), "Iraq": (33.2, 43.7),
    "Syria": (34.8, 38.9), "Afghanistan": (33.9, 67.7), "Saudi Arabia": (23.9, 45.1),
    "United Arab Emirates": (23.4, 53.8), "Singapore": (1.35, 103.8), "Thailand": (15.9, 101.0),
    "Philippines": (12.9, 121.8), "Indonesia": (-0.8, 113.9), "Vietnam": (14.1, 108.3),
    "Pakistan": (30.4, 69.3), "Taiwan": (23.7, 121.0), "Malaysia": (4.2, 102.0),
    "Nigeria": (9.1, 8.7), "South Africa": (-30.6, 22.9), "Kenya": (-0.02, 37.9),
    "Egypt": (26.8, 30.8), "Ghana": (7.9, -1.0), "Ethiopia": (9.1, 40.5),
    "Morocco": (31.8, -7.1), "Sudan": (12.9, 30.2),
    "Australia": (-25.3, 133.8), "New Zealand": (-40.9, 174.9),
}
assert set(COORDS) == set(PLACES), "every country needs a map position"

# Phrases that contain a place word but are not a country (checked first, so they win)
IGNORE = ["latin america", "south america", "north america", "central america"]

_LOOKUP = {}
for _country, (_continent, _terms) in PLACES.items():
    for _t in _terms:
        _LOOKUP[_t] = (_country, _continent)
for _t in IGNORE:
    _LOOKUP[_t] = (None, None)

# (?<!\w) and (?!\w) work like \b but also around "." and "/" (e.g. "u.s.")
_PATTERN = re.compile(
    r"(?<!\w)(" + "|".join(re.escape(t) for t in sorted(_LOOKUP, key=len, reverse=True)) + r")(?!\w)",
    re.I,
)


def find_place(text):
    """Return (country, continent) for the first place named in the text, else (None, None)."""
    m = _PATTERN.search(text)
    if not m:
        return None, None
    return _LOOKUP[m.group(1).lower()]
