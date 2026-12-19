"""Transparent deterministic IT-relevance scoring for company websites.

The audited script used raw substring membership against short phrase lists,
which misfired on words like ``geospatial`` (contains ``spa``) and on vertical
business sites that merely mention software. This module replaces that with
boundary-aware phrase patterns, explicit weights, provider-context checks, and
vertical-business penalties. Every label is explainable from matched evidence.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from scrape_excel_pipeline.contacts.extract import (
    html_title_and_meta,
    visible_text_from_tree,
)
from scrape_excel_pipeline.core.html_doc import parse_html_document

IT_LABEL = "IT_RELEVANT"
NON_IT_LABEL = "NON_IT"
UNCERTAIN_LABEL = "UNCERTAIN"
NOT_FETCHED_LABEL = "NOT_FETCHED"

MAX_CLASSIFIER_TEXT_CHARS = 80_000


def _phrase(phrase: str) -> re.Pattern[str]:
    parts = [re.escape(part) for part in phrase.split()]
    core = r"[\s\-]+".join(parts)
    if phrase and phrase[-1].isalnum():
        core += "s?"
    return re.compile(rf"(?<![A-Za-z0-9]){core}(?![A-Za-z0-9])", re.IGNORECASE)


@dataclass(frozen=True)
class _Cue:
    label: str
    weight: int
    pattern: re.Pattern[str]
    supplier_evidence: bool = False


# (phrase, weight, supplier_evidence). Supplier evidence helps an IT vendor whose
# page also mentions the vertical it serves (for example "hospital software").
_POSITIVE_CUES: tuple[_Cue, ...] = tuple(
    _Cue(label, weight, _phrase(label), supplier)
    for label, weight, supplier in (
        ("custom software development", 4, False),
        ("software development services", 4, False),
        ("software development", 3, False),
        ("software company", 3, False),
        ("software products", 2, False),
        ("software product", 2, False),
        ("product engineering", 3, False),
        ("software engineering", 3, False),
        ("enterprise software", 3, False),
        ("saas", 2, False),
        ("web application development", 4, False),
        ("web application", 2, False),
        ("web development", 3, False),
        ("website development", 2, False),
        ("web design", 1, False),
        ("mobile app development", 4, False),
        ("mobile application development", 4, False),
        ("app development", 3, False),
        ("mobile app", 2, False),
        ("mobile application", 2, False),
        ("android app", 2, False),
        ("ios app", 2, False),
        ("cross-platform app", 2, False),
        ("cloud computing", 2, False),
        ("cloud services", 2, False),
        ("cloud migration", 2, False),
        ("cloud infrastructure", 2, False),
        ("devops", 3, False),
        ("kubernetes", 1, False),
        ("docker", 1, False),
        ("artificial intelligence", 3, False),
        ("machine learning", 3, False),
        ("generative ai", 3, False),
        ("large language model", 3, False),
        ("llm", 2, False),
        ("ai platform", 2, False),
        ("ai-powered", 2, False),
        ("ai solutions", 2, False),
        ("data engineering", 3, False),
        ("data science", 2, False),
        ("data analytics", 1, False),
        ("business intelligence", 1, False),
        ("data platform", 1, False),
        ("cybersecurity", 3, False),
        ("cyber security", 3, False),
        ("information security", 2, False),
        ("it services", 3, False),
        ("it solutions", 3, False),
        ("it consulting", 3, False),
        ("it company", 3, False),
        ("information technology", 3, False),
        ("technology consulting", 3, False),
        ("technology services", 2, False),
        ("technology solutions", 2, False),
        ("technology company", 2, False),
        ("digital transformation", 2, False),
        ("digital product", 2, False),
        ("erp implementation", 3, False),
        ("erp software", 2, False),
        ("crm implementation", 3, False),
        ("crm development", 3, False),
        ("crm software", 1, False),
        ("api development", 2, False),
        ("microservices", 2, False),
        ("automation solutions", 2, False),
        ("it staffing", 2, False),
        ("geospatial", 3, False),
        ("gis", 2, False),
        ("spatial data", 2, False),
        ("mapping software", 3, False),
        ("hospital management software", 5, True),
        ("hospital software", 5, True),
        ("clinic management software", 5, True),
        ("clinic software", 5, True),
        ("healthcare software", 3, False),
        ("laboratory software", 3, False),
        ("hotel management software", 5, True),
        ("restaurant management software", 5, True),
        ("school management software", 5, True),
        ("inventory management software", 3, False),
        ("team workspace", 2, False),
        ("workspace platform", 2, False),
        ("collaboration platform", 2, False),
        ("collaboration software", 2, False),
        ("productivity software", 2, False),
        ("project management software", 2, False),
        ("software testing", 2, False),
        ("qa testing", 2, False),
        ("computer vision", 2, False),
        ("chatbot", 2, False),
        ("django", 1, False),
        ("flask", 1, False),
        ("react", 1, False),
        ("react native", 2, False),
        ("reactjs", 1, False),
        ("node.js", 1, False),
        ("angular", 1, False),
        ("vue.js", 1, False),
        ("typescript", 1, False),
        ("javascript", 1, False),
        ("python", 1, False),
        ("java", 1, False),
        ("spring boot", 1, False),
        ("laravel", 1, False),
        ("flutter", 1, False),
        ("aws", 1, False),
        ("azure", 1, False),
        ("google cloud", 1, False),
        ("postgresql", 1, False),
        ("mongodb", 1, False),
        ("mysql", 1, False),
        ("rest api", 1, False),
        ("graphql", 1, False),
        ("software", 1, False),
    )
)

_PROVIDER_CUES: tuple[_Cue, ...] = tuple(
    _Cue(label, 1, _phrase(label))
    for label in (
        "we provide",
        "we offer",
        "our services",
        "our solutions",
        "what we do",
        "our expertise",
        "services include",
        "we develop",
        "we build",
        "we design",
        "we engineer",
        "we help",
        "clients across",
        "our clients",
        "trusted by",
        "case studies",
        "technology partner",
        "digital agency",
        "it partner",
        "dedicated team",
        "dedicated developers",
        "hire developers",
        "offshore",
        "outsourcing",
        "development company",
        "consulting firm",
        "request a quote",
        "get a quote",
        "request a demo",
        "book a demo",
        "custom solutions",
        "tailored solutions",
        "end-to-end",
    )
)

_NEGATIVE_CUES: tuple[_Cue, ...] = tuple(
    _Cue(label, weight, _phrase(label))
    for label, weight in (
        ("cafe", 2),
        ("coffee shop", 2),
        ("coffee", 1),
        ("restaurant", 2),
        ("bakery", 2),
        ("pastry", 1),
        ("cuisine", 2),
        ("dishes", 1),
        ("dining", 2),
        ("our menu", 2),
        ("hotel", 2),
        ("resort", 2),
        ("hospitality", 2),
        ("guests", 1),
        ("room booking", 2),
        ("reservations", 1),
        ("salon", 2),
        ("spa", 2),
        ("haircut", 2),
        ("gym", 2),
        ("fitness", 1),
        ("dentist", 2),
        ("dental", 2),
        ("clinic", 1),
        ("hospital", 1),
        ("patients", 1),
        ("school", 1),
        ("college", 1),
        ("students", 1),
        ("admissions", 1),
        ("tuition", 2),
        ("boutique", 2),
        ("clothing", 2),
        ("fashion", 1),
        ("accessories", 1),
        ("jewellery", 2),
        ("jewelry", 2),
        ("bridal", 2),
        ("real estate", 2),
        ("travel agency", 2),
        ("tours", 1),
        ("property dealer", 2),
        ("supermarket", 2),
        ("grocery", 2),
    )
)


@dataclass(frozen=True)
class SiteClassification:
    """Explainable IT relevance result for one company website."""

    label: str
    score: int
    negative_score: int
    confidence: float
    evidence: tuple[str, ...]
    negative_evidence: tuple[str, ...]
    provider_hits: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "it_label": self.label,
            "it_score": self.score,
            "it_negative_score": self.negative_score,
            "it_confidence": self.confidence,
            "it_evidence": list(self.evidence),
            "it_negative_evidence": list(self.negative_evidence),
            "it_provider_hits": self.provider_hits,
        }


def _match_cues(text: str, cues: tuple[_Cue, ...]) -> list[tuple[_Cue, int]]:
    """Match each cue at most once, preferring heavier/longer phrases.

    Overlapping phrases such as ``custom software development`` and
    ``software development`` do not both score. This keeps the score additive
    and explainable without double-counting the same words.
    """
    ordered = sorted(cues, key=lambda cue: (-cue.weight, -len(cue.label), cue.label))
    taken: list[tuple[int, int]] = []
    matched: list[tuple[_Cue, int]] = []
    for cue in ordered:
        for match in cue.pattern.finditer(text):
            start, end = match.span()
            if any(start < t_end and t_start < end for t_start, t_end in taken):
                continue
            taken.append((start, end))
            matched.append((cue, cue.weight))
            break
    matched.sort(key=lambda item: (-item[1], item[0].label))
    return matched


def classify_site_text(text: str) -> SiteClassification:
    """Classify text as IT-relevant, non-IT, or uncertain using weighted cues.

    Labels:
    - ``IT_RELEVANT``: non-overlapping positive score at least 4 and at least
      twice the negative vertical score; when vertical terms are present, at
      least one provider/supplier cue must support an IT vendor rather than a
      customer blog.
    - ``NON_IT``: vertical business cues dominate or an IT hint is too weak.
    - ``UNCERTAIN``: not enough evidence either way.
    """
    normalized = re.sub(r"\s+", " ", (text or "").lower())[:MAX_CLASSIFIER_TEXT_CHARS]
    if not normalized.strip():
        return SiteClassification(UNCERTAIN_LABEL, 0, 0, 0.0, (), (), 0)

    positives = _match_cues(normalized, _POSITIVE_CUES)
    negatives = _match_cues(normalized, _NEGATIVE_CUES)
    providers = [cue for cue, _ in _match_cues(normalized, _PROVIDER_CUES)]

    raw_positive = sum(weight for _, weight in positives)
    supplier_hits = sum(1 for cue, _ in positives if cue.supplier_evidence)
    provider_hits = len(providers) + supplier_hits
    provider_bonus = min(2, provider_hits) if raw_positive >= 4 else 0
    positive_score = raw_positive + provider_bonus
    negative_score = sum(weight for _, weight in negatives)
    ratio_ok = positive_score >= 4 and positive_score >= max(4, negative_score * 2)

    if negative_score >= 2 and provider_hits == 0:
        if ratio_ok and positive_score >= 12:
            label = IT_LABEL
        elif ratio_ok:
            label = UNCERTAIN_LABEL
        else:
            label = NON_IT_LABEL
    elif ratio_ok:
        label = IT_LABEL
    elif (negative_score >= 2 and positive_score < max(4, negative_score * 2)) or (
        positive_score == 0 and negative_score >= 1
    ):
        label = NON_IT_LABEL
    else:
        label = UNCERTAIN_LABEL

    evidence = tuple(f"{cue.label} (+{weight})" for cue, weight in positives)
    negative_evidence = tuple(f"{cue.label} (-{weight})" for cue, weight in negatives)
    if provider_bonus:
        provider_names = ", ".join(cue.label for cue in providers) or "vertical software supplier"
        evidence = (*evidence, f"provider context (+{provider_bonus}: {provider_names})")
    confidence = round(min(1.0, max(positive_score, negative_score) / 10.0), 2)
    if label == UNCERTAIN_LABEL:
        confidence = round(min(0.5, confidence), 2)
    return SiteClassification(
        label=label,
        score=positive_score,
        negative_score=negative_score,
        confidence=confidence,
        evidence=evidence,
        negative_evidence=negative_evidence,
        provider_hits=provider_hits,
    )


def classification_text_from_html(body: str, *, max_chars: int = 20_000) -> str:
    """Return title, meta description, headings, and visible body text as one string."""
    if not body or not body.strip():
        return ""
    try:
        tree = parse_html_document(body)
    except Exception:
        return ""
    title, description, headings = html_title_and_meta(tree)
    visible = visible_text_from_tree(tree, max_chars=max_chars)
    return " ".join(part for part in (title, description, headings, visible) if part)


def classify_site_pages(
    bodies: list[str], *, max_chars_per_page: int = 20_000
) -> SiteClassification:
    """Classify a site from its fetched HTML bodies (homepage first)."""
    chunks = [
        classification_text_from_html(body, max_chars=max_chars_per_page) for body in bodies[:3]
    ]
    return classify_site_text(" ".join(chunk for chunk in chunks if chunk))


__all__ = [
    "IT_LABEL",
    "MAX_CLASSIFIER_TEXT_CHARS",
    "NON_IT_LABEL",
    "NOT_FETCHED_LABEL",
    "SiteClassification",
    "UNCERTAIN_LABEL",
    "classification_text_from_html",
    "classify_site_pages",
    "classify_site_text",
]
