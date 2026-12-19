"""PII edge policy: role vs personal emails, foreign domains, phones, redaction."""

from __future__ import annotations

import pytest

from scrape_excel_pipeline.contacts.extract import (
    ContactEvidence,
    IgnoredCandidate,
    PageExtraction,
)
from scrape_excel_pipeline.contacts.policy import (
    EMAIL_REDACTED,
    FOREIGN_DOMAIN_EMAIL_DROPPED,
    OFF_SITE_SOURCE_DROPPED,
    PERSONAL_EMAIL_DROPPED,
    apply_contact_policy,
    email_drop_reason,
    is_role_local_part,
    redact_text,
    redact_value,
)

ROOTS = {"acmesoft.test"}
PAGE = "https://acmesoft.test/contact"


def _email(value: str, source: str = PAGE, context: str = "") -> ContactEvidence:
    return ContactEvidence(value, "mailto_link", source, 0.93, context)


def _phone(value: str, source: str = PAGE, context: str = "") -> ContactEvidence:
    return ContactEvidence(value, "tel_link", source, 0.95, context)


@pytest.mark.parametrize(
    "email",
    [
        "info@acmesoft.test",
        "contact@acmesoft.test",
        "sales@acmesoft.test",
        "support@acmesoft.test",
        "hr@acmesoft.test",
        "careers@acmesoft.test",
        "hello@acmesoft.test",
        "enquiry@acmesoft.test",
        "enquiries@acmesoft.test",
        "inquiry@acmesoft.test",
        "office@acmesoft.test",
        "admin@acmesoft.test",
        "business@acmesoft.test",
        "marketing@acmesoft.test",
        "billing@acmesoft.test",
        "accounts@acmesoft.test",
        "team@acmesoft.test",
        "INFO@mail.acmesoft.test",
    ],
)
def test_role_emails_on_own_domain_are_kept(email: str) -> None:
    assert email_drop_reason(email, ROOTS) is None


@pytest.mark.parametrize(
    "email",
    [
        "john@acmesoft.test",
        "john.smith@acmesoft.test",
        "j.smith@acmesoft.test",
        "john123@acmesoft.test",
        "sales.john@acmesoft.test",
        "hr.priya@acmesoft.test",
        "ceo@acmesoft.test",
    ],
)
def test_person_looking_local_parts_are_personal(email: str) -> None:
    assert email_drop_reason(email, ROOTS) == PERSONAL_EMAIL_DROPPED


@pytest.mark.parametrize(
    "email",
    [
        "info@gmail.com",
        "john.smith@gmail.com",
        "sales@acmesoft-partner.test",
        "info@notacmesoft.test",
        "not-an-email",
    ],
)
def test_foreign_domain_emails_are_dropped(email: str) -> None:
    assert email_drop_reason(email, ROOTS) == FOREIGN_DOMAIN_EMAIL_DROPPED


def test_role_match_is_exact_not_prefix() -> None:
    assert is_role_local_part("sales")
    assert is_role_local_part(" Sales ")
    assert not is_role_local_part("sales.john")
    assert not is_role_local_part("info-priya")


def test_apply_policy_filters_emails_and_counts_unique_drops() -> None:
    page = PageExtraction(
        url=PAGE,
        emails=(
            _email("info@acmesoft.test", context="info@acmesoft.test or john.smith@acmesoft.test"),
            _email("john.smith@acmesoft.test"),
            ContactEvidence("john.smith@acmesoft.test", "visible_text", PAGE, 0.88),
            _email("priya.k@acmesoft.test"),
        ),
        phones=(_phone("+912240001234", context="mail anita.desai@acmesoft.test or call"),),
        ignored=(
            IgnoredCandidate("owner@gmail.com", "email", "visible_text", "off_domain"),
            IgnoredCandidate("you@example.com", "email", "visible_text", "placeholder_domain"),
        ),
    )
    result = apply_contact_policy(page, ROOTS)

    assert [e.value for e in result.page.emails] == ["info@acmesoft.test"]
    assert result.page.emails[0].context == f"info@acmesoft.test or {EMAIL_REDACTED}"
    assert [p.value for p in result.page.phones] == ["+912240001234"]
    assert "anita.desai" not in result.page.phones[0].context
    assert result.page.ignored == ()
    assert result.dropped == {PERSONAL_EMAIL_DROPPED: 2, FOREIGN_DOMAIN_EMAIL_DROPPED: 1}
    assert all("john" not in digest for _, digest in result.dropped_keys)


def test_apply_policy_drops_contacts_from_off_site_pages() -> None:
    off_site = "https://directory.example.org/acme"
    page = PageExtraction(
        url=off_site,
        emails=(_email("info@acmesoft.test", source=off_site),),
        phones=(_phone("+912240001234", source=off_site),),
    )
    result = apply_contact_policy(page, ROOTS)
    assert result.page.emails == ()
    assert result.page.phones == ()
    assert result.dropped == {OFF_SITE_SOURCE_DROPPED: 2}


def test_apply_policy_keeps_phones_from_own_site() -> None:
    page = PageExtraction(
        url=PAGE,
        phones=(
            _phone("+912240001234"),
            ContactEvidence("+919845012345", "whatsapp_link", PAGE, 0.95, "WhatsApp link"),
        ),
    )
    result = apply_contact_policy(page, ROOTS)
    assert [p.value for p in result.page.phones] == ["+912240001234", "+919845012345"]
    assert not result.dropped


def _cfemail(value: str, key: int = 0x42) -> str:
    return f"{key:02x}" + "".join(f"{ord(ch) ^ key:02x}" for ch in value)


def test_redact_text_covers_plain_mailto_encoded_obfuscated_and_cfemail() -> None:
    personal_cf = _cfemail("priya.k@acmesoft.test")
    role_cf = _cfemail("sales@acmesoft.test")
    html = (
        '<a href="mailto:john.smith@acmesoft.test">John</a> '
        "jane%40acmesoft.test "
        "ravi&#64;acmesoft.test "
        "rahul (at) acmesoft (dot) test "
        "owner@gmail.com "
        f'<span data-cfemail="{personal_cf}">x</span> '
        f'<a href="/cdn-cgi/l/email-protection#{role_cf}">y</a> '
        '<img src="logo@2x.png"> '
        "info@acmesoft.test"
    )
    redacted = redact_text(html, ROOTS)
    for leaked in ("john.smith", "jane", "ravi", "rahul", "owner@gmail", personal_cf):
        assert leaked not in redacted
    assert "info@acmesoft.test" in redacted
    assert role_cf in redacted
    assert "logo@2x.png" in redacted
    assert redacted.count(EMAIL_REDACTED) == 5


def test_redact_text_is_noop_without_emails() -> None:
    assert redact_text("", ROOTS) == ""
    assert redact_text("Call +91 22 4000 1234", ROOTS) == "Call +91 22 4000 1234"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ('"email": "john.smith\\u0040acmesoft.test"', '"email": "[email-redacted]"'),
        ("mailto:john%2Esmith%40acmesoft.test", "mailto:[email-redacted]"),
        ("john&#46;smith&#64;acmesoft.test", "[email-redacted]"),
        ("john&#46smith&#64acmesoft.test", "[email-redacted]"),
        ("%6A%6Fhn@acmesoft.test", "[email-redacted]"),
        ("john&#x40;acmesoft.test", "[email-redacted]"),
        ("john&#X40;acmesoft&#x2E;test", "[email-redacted]"),
        ("john&commat;acmesoft&period;test", "[email-redacted]"),
        ("var e = 'john\\x40acmesoft.test';", "var e = '[email-redacted]';"),
        ("john\\u002esmith\\u0040acmesoft\\u002etest", "[email-redacted]"),
        ("owner%40gmail.com", "[email-redacted]"),
        ("john (at) acmesoft [dot] test", "[email-redacted]"),
        ("%2522john%2540acmesoft.test", "[email-redacted]"),
    ],
)
def test_redact_text_replaces_whole_encoded_address(raw: str, expected: str) -> None:
    assert redact_text(raw, ROOTS) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "info\\u0040acmesoft.test",
        "sales%40acmesoft.test",
        "mailto:support&#64;acmesoft.test",
        "\\u0022hello\\u0040acmesoft.test\\u0022",
        "careers&commat;acmesoft.test",
        "@media screen and (max-width: 600px)",
        "srcset='logo@2x.png 2x'",
    ],
)
def test_redact_text_keeps_role_emails_and_non_emails_in_any_encoding(raw: str) -> None:
    assert redact_text(raw, ROOTS) == raw


def test_redact_text_is_linear_on_long_escape_runs() -> None:
    import time

    started = time.perf_counter()
    for chunk in ("&#1234567", "&nbsp;", "%41", "\\u0041", "a"):
        assert redact_text(chunk * 100_000, ROOTS) == chunk * 100_000
    assert time.perf_counter() - started < 10


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("john.doe@gmail.com", "[email-redacted]"),
        ("mailto:priya@beta.in", "mailto:[email-redacted]"),
        ("priya%40beta", "[email-redacted]"),
        ("https://acme.test/", "https://acme.test/"),
        ("", ""),
    ],
)
def test_redact_value_trusts_no_domain(raw: str, expected: str) -> None:
    assert redact_value(raw) == expected
