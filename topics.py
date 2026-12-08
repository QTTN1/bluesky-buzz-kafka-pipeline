"""Keyword -> topic tagging and VADER sentiment scoring."""
import re

TOPIC_KEYWORDS = {
    "fashion": [
        "fashion", "fashion design", "fashion designer", "couture", "runway",
        "fashion week", "met gala", "outfit", "ootd", "fit check", "streetwear",
        "red carpet outfit", "fashion show", "fashionista",
        "skirt", "dress", "jacket", "sneakers", "heels", "purse", "handbag",
        "jewelry", "bracelet", "necklace", "earrings", "sunglasses"
    ],
    "beauty_makeup": [
        "makeup", "mua", "grwm", "get ready with me", "skincare", "lipstick",
        "mascara", "eyeliner", "blush", "beauty", "makeup tutorial", "foundation shade",
        "concealer", "highlighter", "contour", "eyeshadow",
        "lip gloss", "lip liner", "bronzer", "eyebrow", "moisturizer", "sunscreen", "serum",
        "manicure", "nail art", "k-beauty", "skin care", "cosmetics", "perfume"
    ],
    "web_design": [
        "web design", "webdesign", "ux", "ui design", "ui/ux", "figma", "css",
        "typography", "design system", "landing page", "branding", "responsive design",
        "user experience", "user interface", "web designer", "website design", "wireframe",
        "webflow", "wordpress", "squarespace", "tailwind", "html", "frontend", "front-end",
        "interaction design", "visual design", "graphic design", "logo design", "ui kit",
        "color palette"
    ],
    "film_tv_streaming": [
        "netflix", "hbo", "hulu", "disney", "prime video", "apple tv", "movie",
        "film", "trailer", "tv show", "season finale", "oscars", "emmys",
        "box office", "streaming", "starz", "peacock", "paramount+", "showtime", 
        "documentary", "tv series", "season premiere", "pilot episode"
    ],
    "youtube": ["youtube", "youtuber", "vlog", "content creator"],
    "politics": [
        "congress", "senate", "election", "president", "democrat", "republican",
        "supreme court", "white house", "ballot", "legislation", "house of representatives",
        "political party", "election campaign", "political debate", "political rally", "political protest", 
        "political scandal", "political ideology", "political campaign", "political candidate", "political platform",
        "political agenda", "policy proposal"
    ],
    "dei": [
        "diversity", "inclusion", "equity", "dei", "affirmative action",
        "representation", "lgbtq", "civil rights",
    ],
}

_PATTERNS = {
    topic: re.compile(r"\b(" + "|".join(re.escape(k) for k in sorted(kws, key=len, reverse=True)) + r")\b", re.I)
    for topic, kws in TOPIC_KEYWORDS.items()
}


def classify(text):
    """Return (topic, matched_keyword) for the first topic that matches, else None."""
    for topic, pattern in _PATTERNS.items():
        m = pattern.search(text)
        if m:
            return topic, m.group(1).lower()
    return None


from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

_ANALYZER = SentimentIntensityAnalyzer()


def sentiment(text):
    """VADER compound score in [-1, 1] (handles negation, intensity words, caps and emoji)."""
    return _ANALYZER.polarity_scores(text)["compound"]
