"""One-to-one company matching: website-root join, then fuzzy company-name fallback."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from rapidfuzz import fuzz, process

from scrape_excel_pipeline.scoring.io import CompanyRecord

NAME_THRESHOLD = 90.0
# Both sides have (different) websites: only a near-identical name counts, so the
# website metric can report "right company, wrong site" without loose pairings.
CROSS_SITE_THRESHOLD = 97.0
CITY_BOOST = 5.0
DOMAIN_SCORE = 1000.0
# Names this short (or single-token) only match when identical: "acme" must not
# pair with "acme infotech" at WRatio 90.
SHORT_NAME_CHARS = 6


@dataclass(frozen=True)
class MatchPair:
    ref_index: int
    our_index: int
    method: str  # "domain" or "name"
    score: float


def same_city(left: str, right: str) -> bool:
    """Equal or contained (a reference address column usually contains the city)."""
    if not left or not right:
        return False
    return left == right or left in right or right in left


def _is_short(name_norm: str) -> bool:
    return len(name_norm) < SHORT_NAME_CHARS or len(name_norm.split()) < 2


def match_companies(
    reference: Sequence[CompanyRecord],
    ours: Sequence[CompanyRecord],
    threshold: float = NAME_THRESHOLD,
) -> list[MatchPair]:
    """Greedy one-to-one matching by best score.

    1. Equal registrable website roots always win (score ``DOMAIN_SCORE``).
    2. Otherwise companies are paired by RapidFuzz ``WRatio`` on normalized names;
       a same-city pair gets ``+CITY_BOOST`` before the threshold check. The
       threshold is ``threshold`` when either side lacks a website and
       ``CROSS_SITE_THRESHOLD`` when both have different websites (so website
       accuracy can flag "found the company on the wrong site").
    3. Short or single-token names match only when identical.
    Ties break on input order so results are deterministic.
    """
    candidates: list[tuple[float, int, int, str]] = []
    ours_by_root: dict[str, list[int]] = {}
    for j, company in enumerate(ours):
        if company.root:
            ours_by_root.setdefault(company.root, []).append(j)
    for i, ref in enumerate(reference):
        for j in ours_by_root.get(ref.root, []) if ref.root else []:
            candidates.append((DOMAIN_SCORE, i, j, "domain"))

    our_names = {j: company.name_norm for j, company in enumerate(ours) if company.name_norm}
    floor = threshold - CITY_BOOST
    if our_names:
        for i, ref in enumerate(reference):
            if not ref.name_norm:
                continue
            hits = process.extract(
                ref.name_norm,
                our_names,
                scorer=fuzz.WRatio,
                score_cutoff=floor,
                limit=None,
            )
            for _choice, raw_score, j in hits:
                our = ours[j]
                if ref.root and our.root and ref.root == our.root:
                    continue  # already a domain candidate
                if (_is_short(ref.name_norm) or _is_short(our.name_norm)) and (
                    ref.name_norm != our.name_norm
                ):
                    continue
                cross_site = bool(ref.root and our.root)
                score = float(raw_score)
                if same_city(ref.city, our.city):
                    score += CITY_BOOST
                if score >= (CROSS_SITE_THRESHOLD if cross_site else threshold):
                    candidates.append((min(score, 100.0 + CITY_BOOST), i, j, "name"))

    candidates.sort(key=lambda item: (-item[0], item[1], item[2]))
    used_ref: set[int] = set()
    used_our: set[int] = set()
    pairs: list[MatchPair] = []
    for score, i, j, method in candidates:
        if i in used_ref or j in used_our:
            continue
        used_ref.add(i)
        used_our.add(j)
        pairs.append(MatchPair(ref_index=i, our_index=j, method=method, score=score))
    pairs.sort(key=lambda pair: pair.ref_index)
    return pairs
