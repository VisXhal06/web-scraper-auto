"""Pure scoring metrics: coverage, per-field precision/recall/F1, validity, composite.

Reference emails are classified with the contacts PII policy first. Personal,
foreign-domain and free-mail emails are excluded from scoring because the pipeline
drops them by design; only their counts are kept, never the values. Our emails get
the same policy on load (``io.load_output``).

Cross-site pairs (matched by name while both sides have different website roots)
count as a website miss, but their emails and phones are unverified: neither false
positives nor false negatives.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from scrape_excel_pipeline.contacts.policy import (
    FOREIGN_DOMAIN_EMAIL_DROPPED,
    PERSONAL_EMAIL_DROPPED,
)
from scrape_excel_pipeline.scoring.io import CompanyRecord
from scrape_excel_pipeline.scoring.match import MatchPair, same_city
from scrape_excel_pipeline.scoring.normalize import (
    FREE_MAIL_DOMAIN,
    email_exclusion_reason,
    is_valid_e164,
    is_valid_email,
)

DEFAULT_WEIGHTS: dict[str, float] = {
    "coverage": 35.0,
    "email_f1": 20.0,
    "phone_f1": 20.0,
    "website": 10.0,
    "validity": 10.0,
    "duplicates": 5.0,
}
FILL_FIELDS: tuple[str, ...] = ("company", "website", "email", "phone", "city", "category")
_PIPELINE_LABELS = frozenset({"it relevant", "non it", "uncertain"})


def parse_weights(items: Iterable[str]) -> dict[str, float]:
    """Parse ``key=value`` overrides (repeatable or comma-separated) onto the defaults."""
    weights = dict(DEFAULT_WEIGHTS)
    for item in items:
        for part in str(item).split(","):
            if not part.strip():
                continue
            key, sep, raw = part.partition("=")
            key = key.strip().casefold()
            if not sep or key not in DEFAULT_WEIGHTS:
                raise ValueError(f"Invalid --weights {part!r}; keys: {', '.join(DEFAULT_WEIGHTS)}")
            try:
                value = float(raw)
            except ValueError as exc:
                raise ValueError(f"Weight for {key!r} must be a number") from exc
            if value < 0 or value != value or value == float("inf"):
                raise ValueError(f"Weight for {key!r} must be a finite number >= 0")
            weights[key] = value
    if sum(weights.values()) <= 0:
        raise ValueError("At least one weight must be > 0")
    return weights


@dataclass
class FieldCounts:
    tp: int = 0
    fp: int = 0
    fn: int = 0

    @property
    def precision(self) -> float | None:
        total = self.tp + self.fp
        return self.tp / total if total else None

    @property
    def recall(self) -> float | None:
        total = self.tp + self.fn
        return self.tp / total if total else None

    @property
    def f1(self) -> float | None:
        if self.tp + self.fp + self.fn == 0:
            return None
        denominator = 2 * self.tp + self.fp + self.fn
        return 2 * self.tp / denominator

    def as_dict(self) -> dict[str, Any]:
        return {
            "tp": self.tp,
            "fp": self.fp,
            "fn": self.fn,
            "precision": self.precision,
            "recall": self.recall,
            "f1": self.f1,
        }


@dataclass(frozen=True)
class EmailSplit:
    scorable: frozenset[str]
    personal: int
    foreign: int
    invalid: int
    free_mail: int = 0


def classify_reference_emails(emails: Iterable[str], roots: Iterable[str]) -> EmailSplit:
    """Split reference emails into scorable role mailboxes and excluded counts."""
    site_roots = {root for root in roots if root}
    scorable: set[str] = set()
    personal = foreign = invalid = free_mail = 0
    for email in emails:
        if not is_valid_email(email):
            invalid += 1
            continue
        reason = email_exclusion_reason(email, site_roots)
        if reason is None:
            scorable.add(email)
        elif reason == FREE_MAIL_DOMAIN:
            free_mail += 1
        elif reason == PERSONAL_EMAIL_DROPPED:
            personal += 1
        elif reason == FOREIGN_DOMAIN_EMAIL_DROPPED:
            foreign += 1
    return EmailSplit(frozenset(scorable), personal, foreign, invalid, free_mail)


def is_cross_site(pair: MatchPair, ref: CompanyRecord, our: CompanyRecord) -> bool:
    """Name-matched pair whose sides have different (non-empty) website roots."""
    return pair.method == "name" and bool(ref.root and our.root) and ref.root != our.root


@dataclass
class Misses:
    """Per-company miss rows for the Misses workbook (never personal emails)."""

    missed_emails: list[dict[str, str]] = field(default_factory=list)
    missed_phones: list[dict[str, str]] = field(default_factory=list)
    unverified_values: list[dict[str, str]] = field(default_factory=list)
    website_mismatches: list[dict[str, str]] = field(default_factory=list)
    unmatched_reference: list[dict[str, str]] = field(default_factory=list)
    extra_companies: list[dict[str, str]] = field(default_factory=list)


@dataclass
class ScoreResult:
    score: float
    components: dict[str, float | None]
    weights: dict[str, float]
    weights_used: dict[str, float]
    metrics: dict[str, Any]
    counts: dict[str, int]
    fill_rates: dict[str, dict[str, float]]
    notes: list[str]
    misses: Misses

    def as_dict(self) -> dict[str, Any]:
        return {
            "score": self.score,
            "components": self.components,
            "weights": self.weights,
            "weights_used": self.weights_used,
            "metrics": self.metrics,
            "counts": self.counts,
            "fill_rates": self.fill_rates,
            "notes": self.notes,
        }


def _ratio(numerator: int, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def _fill_rates(companies: Sequence[CompanyRecord]) -> dict[str, float]:
    total = len(companies)
    if not total:
        return dict.fromkeys(FILL_FIELDS, 0.0)
    checks = {
        "company": lambda c: bool(c.name),
        "website": lambda c: bool(c.root),
        "email": lambda c: bool(c.emails),
        "phone": lambda c: bool(c.phones),
        "city": lambda c: bool(c.city),
        "category": lambda c: bool(c.category),
    }
    return {
        name: sum(1 for company in companies if check(company)) / total
        for name, check in checks.items()
    }


def _display(company: CompanyRecord) -> str:
    return company.name or company.root or company.key


def compute_score(
    reference: Sequence[CompanyRecord],
    ours: Sequence[CompanyRecord],
    pairs: Sequence[MatchPair],
    weights: Mapping[str, float] | None = None,
) -> ScoreResult:
    """Compute every metric and the weighted 0-100 composite. Pure."""
    if not reference:
        raise ValueError("Reference file has no company rows")
    weights = dict(weights or DEFAULT_WEIGHTS)
    notes: list[str] = []
    misses = Misses()
    pair_by_ref = {pair.ref_index: pair for pair in pairs}

    # PII split of every reference company (own roots = reference root + matched root;
    # a cross-site match never lends the other site's root).
    splits: list[EmailSplit] = []
    cross_site: set[int] = set()
    for i, ref in enumerate(reference):
        pair = pair_by_ref.get(i)
        roots = {ref.root}
        if pair is not None:
            if is_cross_site(pair, ref, ours[pair.our_index]):
                cross_site.add(i)
            else:
                roots.add(ours[pair.our_index].root)
        splits.append(classify_reference_emails(ref.emails, roots))
    ref_has_email = any(split.scorable for split in splits)
    ref_has_phone = any(ref.phones for ref in reference)
    ref_has_website = any(ref.root for ref in reference)

    email = FieldCounts()
    phone = FieldCounts()
    website_checked = website_equal = 0
    city_checked = city_equal = 0
    label_checked = label_equal = 0
    unverified_emails = unverified_phones = 0
    ref_labels = {ref.category for ref in reference if ref.category}
    labels_comparable = bool(ref_labels) and ref_labels <= _PIPELINE_LABELS

    for i, ref in enumerate(reference):
        split = splits[i]
        pair = pair_by_ref.get(i)
        if pair is None:
            misses.unmatched_reference.append(
                {
                    "company": ref.name,
                    "website": ref.root,
                    "city": ref.city,
                    "role_emails": "; ".join(sorted(split.scorable)),
                    "phones": "; ".join(sorted(ref.phones)),
                }
            )
            continue
        our = ours[pair.our_index]
        label = _display(ref)
        if ref.root:
            website_checked += 1
            if our.root == ref.root:
                website_equal += 1
            else:
                misses.website_mismatches.append(
                    {
                        "company": label,
                        "reference_website": ref.root,
                        "our_website": our.root,
                        "match_method": pair.method,
                        "match_score": f"{pair.score:.1f}",
                    }
                )
        if ref.city and our.city:
            city_checked += 1
            city_equal += int(same_city(ref.city, our.city))
        if labels_comparable and ref.category and our.category:
            label_checked += 1
            label_equal += int(ref.category == our.category)
        if i in cross_site:
            # Right name, different site: values cannot be compared fairly.
            unverified_emails += len(our.emails)
            unverified_phones += len(our.phones)
            continue

        for field_name, ref_values, our_values, field_counts, miss_rows in (
            ("email", set(split.scorable), our.emails, email, misses.missed_emails),
            ("phone", ref.phones, our.phones, phone, misses.missed_phones),
        ):
            if not ref_values:
                if field_name == "email":
                    unverified_emails += len(our_values)
                else:
                    unverified_phones += len(our_values)
                continue
            hits = ref_values & our_values
            field_counts.tp += len(hits)
            field_counts.fn += len(ref_values - our_values)
            field_counts.fp += len(our_values - ref_values)
            for value in sorted(ref_values - our_values):
                miss_rows.append(
                    {"company": label, "website": ref.root or our.root, field_name: value}
                )
            for value in sorted(our_values - ref_values):
                misses.unverified_values.append(
                    {
                        "company": label,
                        "website": our.root,
                        "field": field_name,
                        "our_value": value,
                        "status": "not_in_reference",
                    }
                )

    matched_our = {pair.our_index for pair in pairs}
    for j, our in enumerate(ours):
        if j not in matched_our:
            misses.extra_companies.append(
                {
                    "company": our.name,
                    "website": our.root,
                    "emails": str(len(our.emails)),
                    "phones": str(len(our.phones)),
                    "status": "unverified",
                }
            )

    # Validity and duplicates are measured on our whole output.
    our_email_values = [value for our in ours for value in our.emails]
    valid_emails = sum(1 for value in our_email_values if is_valid_email(value))
    our_phone_values = [value for our in ours for value in our.phones]
    valid_phones = sum(1 for value in our_phone_values if is_valid_e164(value))
    invalid_phones = sum(our.invalid_phones for our in ours)
    total_values = len(our_email_values) + len(our_phone_values) + invalid_phones
    validity = _ratio(valid_emails + valid_phones, total_values)
    value_rows = sum(our.value_rows for our in ours)
    duplicate_values = sum(our.duplicate_values for our in ours)
    duplicate_rate = _ratio(duplicate_values, value_rows)

    matched = len(pairs)
    coverage = matched / len(reference)
    website_accuracy = _ratio(website_equal, website_checked)

    components: dict[str, float | None] = {
        "coverage": coverage,
        "email_f1": email.f1 if ref_has_email else None,
        "phone_f1": phone.f1 if ref_has_phone else None,
        "website": website_accuracy if ref_has_website else None,
        "validity": validity,
        "duplicates": None if duplicate_rate is None else 1.0 - duplicate_rate,
    }
    if not ref_has_email:
        notes.append(
            "email_f1 excluded: reference has no scorable role emails (weights renormalized)"
        )
    elif components["email_f1"] is None:
        notes.append("email_f1 excluded: no reference emails on matched companies")
    if not ref_has_phone:
        notes.append("phone_f1 excluded: reference has no valid phones (weights renormalized)")
    elif components["phone_f1"] is None:
        notes.append("phone_f1 excluded: no reference phones on matched companies")
    if not ref_has_website:
        notes.append("website excluded: reference has no usable websites (weights renormalized)")
    elif components["website"] is None:
        notes.append("website excluded: no matched company has a reference website")
    if validity is None:
        notes.append("validity excluded: our output has no email/phone values")
    if duplicate_rate is None:
        notes.append("duplicates excluded: our output has no email/phone values")

    weights_used = {
        key: float(weights.get(key, 0.0))
        for key, value in components.items()
        if value is not None and float(weights.get(key, 0.0)) > 0
    }
    total_weight = sum(weights_used.values())
    if matched == 0:
        score = 0.0
        notes.append("score forced to 0: no reference company matched our output")
    elif total_weight <= 0:
        score = 0.0
        notes.append("score is 0: no weighted component is available")
    else:
        weighted = sum(weights_used[key] * float(components[key] or 0.0) for key in weights_used)
        score = round(100.0 * weighted / total_weight, 2)
    if total_weight > 0 and set(weights_used) != {k for k, w in weights.items() if w > 0}:
        notes.append(
            "weights renormalized over: "
            + ", ".join(f"{key}={weights_used[key]:g}" for key in weights_used)
        )

    personal = sum(split.personal for split in splits)
    foreign = sum(split.foreign for split in splits)
    free_mail = sum(split.free_mail for split in splits)
    invalid_ref_emails = sum(split.invalid for split in splits)
    our_excluded = sum(our.excluded_emails for our in ours)
    if personal or foreign or free_mail:
        notes.append(
            f"excluded from scoring by PII policy: {personal} personal, {foreign} "
            f"foreign-domain and {free_mail} free-mail reference emails (values not shown)"
        )
    if our_excluded:
        notes.append(
            f"excluded from scoring by PII policy: {our_excluded} of our emails "
            "(personal, foreign-domain or free-mail; values not shown)"
        )
    if cross_site:
        notes.append(
            f"{len(cross_site)} cross-site pairs (same name, different website): counted as "
            "website misses; their emails/phones are unverified"
        )

    metrics: dict[str, Any] = {
        "coverage": coverage,
        "website_accuracy": website_accuracy,
        "email": email.as_dict(),
        "phone": phone.as_dict(),
        "city_agreement": _ratio(city_equal, city_checked),
        "label_agreement": _ratio(label_equal, label_checked),
        "validity": validity,
        "duplicate_rate": duplicate_rate,
    }
    if city_checked == 0:
        notes.append("city agreement n/a: city missing on one side")
    if not labels_comparable:
        notes.append("label agreement n/a: reference labels are not IT_RELEVANT/NON_IT/UNCERTAIN")
    counts = {
        "reference_companies": len(reference),
        "our_companies": len(ours),
        "matched": matched,
        "matched_by_domain": sum(1 for pair in pairs if pair.method == "domain"),
        "matched_by_name": sum(1 for pair in pairs if pair.method == "name"),
        "unmatched_reference": len(reference) - matched,
        "extras_unverified": len(ours) - matched,
        "website_checked": website_checked,
        "cross_site_pairs": len(cross_site),
        "reference_role_emails": sum(len(split.scorable) for split in splits),
        "reference_personal_emails_excluded": personal,
        "reference_foreign_emails_excluded": foreign,
        "reference_free_mail_emails_excluded": free_mail,
        "reference_invalid_emails": invalid_ref_emails,
        "reference_phones": sum(len(ref.phones) for ref in reference),
        "reference_invalid_phones": sum(ref.invalid_phones for ref in reference),
        "our_emails": len(our_email_values),
        "our_emails_excluded_by_policy": our_excluded,
        "our_phones": len(our_phone_values),
        "our_invalid_values": total_values - valid_emails - valid_phones,
        "our_duplicate_values": duplicate_values,
        "unverified_emails": unverified_emails,
        "unverified_phones": unverified_phones,
    }
    return ScoreResult(
        score=score,
        components=components,
        weights=dict(weights),
        weights_used=weights_used,
        metrics=metrics,
        counts=counts,
        fill_rates={"reference": _fill_rates(reference), "ours": _fill_rates(ours)},
        notes=notes,
        misses=misses,
    )
