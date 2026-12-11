import heapq
import math
import re
from collections import Counter, defaultdict

from config import STOPWORDS, SYNONYM_GROUPS, TEXT_FIXES

TOKEN_RE = re.compile(r"[a-z0-9]+")
SYN_WEIGHT = 0.6  # terms added via synonyms get a lower weight than the original query terms


def normalize_text(text):
    t = text.lower()
    for a, b in TEXT_FIXES:
        t = t.replace(a, b)
    return t


def stem(tok):
    # very light stemmer: only strips a plural 's' (developers -> developer)
    if len(tok) > 3 and tok.endswith("s") and not tok.endswith("ss"):
        return tok[:-1]
    return tok


def tokenize(text):
    toks = [t for t in TOKEN_RE.findall(normalize_text(text)) if t not in STOPWORDS]
    return [stem(t) for t in toks]


def bigrams(toks):
    return ["_".join(p) for p in zip(toks, toks[1:])]


def doc_terms(doc):
    # title repeated 3 times so title matches weigh more (poor man's BM25F)
    terms = []
    title = tokenize(doc["title"])
    terms += (title + bigrams(title)) * 3
    for skill in doc["skills"]:
        st = tokenize(skill)
        terms += st + bigrams(st)
    desc = tokenize(doc["description"])
    terms += desc + bigrams(desc)
    return terms


_GROUPS = [[tuple(tokenize(p)) for p in g] for g in SYNONYM_GROUPS]


def _contains(seq, sub):
    n = len(sub)
    return n > 0 and any(tuple(seq[i:i + n]) == sub for i in range(len(seq) - n + 1))


def _phrase_terms(toks):
    # multi-word phrases are matched via bigram terms, single words directly
    return [toks[0]] if len(toks) == 1 else bigrams(list(toks))


def expand_query(query, use_synonyms=True):
    qt = tokenize(query)
    weights = {}
    for t in qt + bigrams(qt):
        weights[t] = 1.0
    expanded = []
    if use_synonyms:
        for group in _GROUPS:
            hit = [p for p in group if _contains(qt, p)]
            if not hit:
                continue
            for phrase in group:
                if phrase in hit:
                    continue
                for term in _phrase_terms(phrase):
                    if term not in weights:
                        weights[term] = SYN_WEIGHT
                        expanded.append(term)
    return weights, expanded


class BM25Index:
    def __init__(self, k1=1.5, b=0.75):
        self.k1, self.b = k1, b
        self.postings = defaultdict(dict)  # term -> {doc_id: tf}
        self.doc_len = []
        self.docs = []
        self.total_len = 0

    def add(self, doc):
        # incremental add: only this doc's term postings are updated, no full re-index
        did = len(self.docs)
        terms = doc_terms(doc)
        self.docs.append(doc)
        self.doc_len.append(len(terms))
        self.total_len += len(terms)
        for term, tf in Counter(terms).items():
            self.postings[term][did] = tf
        return did

    def build(self, docs):
        for d in docs:
            self.add(d)
        return self

    def search(self, query, k=10, use_synonyms=True, filters=None):
        weights, expanded = expand_query(query, use_synonyms)
        n = len(self.docs)
        avgdl = self.total_len / max(n, 1)
        scores = defaultdict(float)
        for term, w in weights.items():
            plist = self.postings.get(term)
            if not plist:
                continue
            idf = math.log(1 + (n - len(plist) + 0.5) / (len(plist) + 0.5))
            for did, tf in plist.items():
                norm = tf + self.k1 * (1 - self.b + self.b * self.doc_len[did] / avgdl)
                scores[did] += w * idf * tf * (self.k1 + 1) / norm
        ranked = [(d, s) for d, s in scores.items() if filters is None or filters(self.docs[d])]
        if k is None:
            ranked.sort(key=lambda x: (-x[1], x[0]))
        else:
            ranked = heapq.nlargest(k, ranked, key=lambda x: (x[1], -x[0]))
        return ranked, expanded


class SubstringSearch:
    # baseline: every query word must appear in the text as a substring (AND); ranking = number of occurrences
    def __init__(self):
        self.docs, self.texts = [], []

    def add(self, doc):
        self.docs.append(doc)
        self.texts.append(f"{doc['title']} {' '.join(doc['skills'])} {doc['description']}".lower())
        return len(self.docs) - 1

    def build(self, docs):
        for d in docs:
            self.add(d)
        return self

    def search(self, query, k=10, filters=None, **_):
        words = query.lower().split()
        out = []
        for i, text in enumerate(self.texts):
            if words and all(w in text for w in words):
                if filters is None or filters(self.docs[i]):
                    out.append((i, float(sum(text.count(w) for w in words))))
        out.sort(key=lambda x: (-x[1], x[0]))
        return (out if k is None else out[:k]), []


def build_engines(docs):
    return BM25Index().build(docs), SubstringSearch().build(docs)
