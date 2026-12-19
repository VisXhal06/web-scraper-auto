"""Contact extraction on synthetic company pages, plus IT classifier labels."""

from __future__ import annotations

from pathlib import Path

from scrape_excel_pipeline.contacts.classifier import (
    IT_LABEL,
    NON_IT_LABEL,
    UNCERTAIN_LABEL,
    classify_site_pages,
    classify_site_text,
)
from scrape_excel_pipeline.contacts.extract import (
    extract_contacts_from_html,
    merge_extractions,
)
from scrape_excel_pipeline.contacts.policy import apply_contact_policy

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "contacts"


def _read(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def test_contact_page_extracts_mailto_tel_and_cfemail() -> None:
    url = "https://acmesoft.test/contact-us"
    page = extract_contacts_from_html(_read("acmesoft_contact.html"), url, {"acmesoft.test"})
    emails = {e.value for e in page.emails}
    assert {"info@acmesoft.test", "sales@acmesoft.test", "priya.k@acmesoft.test"} <= emails
    assert "john.smith@acmesoft.test" in emails
    assert "rahul@acmesoft.test" in emails  # (at)/(dot) de-obfuscation
    assert all(not e.endswith("gmail.com") for e in emails)
    assert {(e.value, e.method) for e in page.emails} >= {
        ("sales@acmesoft.test", "cfemail"),
        ("info@acmesoft.test", "mailto_link"),
    }
    assert [p.value for p in page.phones if p.method == "tel_link"] == ["+912240001234"]
    assert any(i.reason == "off_domain" for i in page.ignored)


def test_policy_after_extraction_keeps_only_role_emails() -> None:
    url = "https://acmesoft.test/contact-us"
    page = extract_contacts_from_html(_read("acmesoft_contact.html"), url, {"acmesoft.test"})
    result = apply_contact_policy(page, {"acmesoft.test"})
    profile = merge_extractions([result.page])
    assert profile.email_values == ["sales@acmesoft.test", "info@acmesoft.test"]
    assert profile.primary_phone == "+912240001234"
    assert result.dropped["personal_email_dropped"] == 3


def test_personal_name_email_page_yields_only_role_address() -> None:
    url = "https://nimbuslabs.test/"
    page = extract_contacts_from_html(_read("nimbus_home.html"), url, {"nimbuslabs.test"})
    assert "anita.desai@nimbuslabs.test" in {e.value for e in page.emails}
    filtered = apply_contact_policy(page, {"nimbuslabs.test"}).page
    assert [e.value for e in filtered.emails] == ["support@nimbuslabs.test"]
    assert [p.value for p in filtered.phones] == ["+911145678901"]
    assert all("anita" not in p.context for p in filtered.phones)


def test_json_ld_organisation_and_whatsapp() -> None:
    url = "https://brewcafe.test/"
    page = extract_contacts_from_html(_read("brewcafe_home.html"), url, {"brewcafe.test"})
    assert [(e.value, e.method) for e in page.emails] == [("hello@brewcafe.test", "json_ld")]
    phones = {(p.value, p.method) for p in page.phones}
    assert ("+918041112222", "json_ld") in phones
    assert ("+919845012345", "whatsapp_link") in phones
    profile = merge_extractions([page])
    assert profile.whatsapp_number == "+919845012345"


def test_script_and_hidden_text_are_not_scanned() -> None:
    html = (
        "<html><body><script>var x = 'info@acmesoft.test';</script>"
        '<p style="display:none">sales@acmesoft.test</p>'
        "<p>Nothing here</p></body></html>"
    )
    page = extract_contacts_from_html(html, "https://acmesoft.test/", {"acmesoft.test"})
    assert page.emails == ()


def test_classifier_labels_it_vendor() -> None:
    result = classify_site_pages([_read("acmesoft_home.html"), _read("acmesoft_about.html")])
    assert result.label == IT_LABEL
    assert any("custom software development" in item for item in result.evidence)


def test_classifier_labels_cafe_non_it() -> None:
    result = classify_site_pages([_read("brewcafe_home.html")])
    assert result.label == NON_IT_LABEL
    assert result.negative_score > result.score


def test_classifier_uncertain_on_thin_text_and_no_substring_misfire() -> None:
    assert classify_site_text("").label == UNCERTAIN_LABEL
    assert classify_site_text("Welcome to our homepage").label == UNCERTAIN_LABEL
    geo = classify_site_text("Geospatial mapping software and GIS spatial data services")
    assert geo.label == IT_LABEL
    assert not any(item.startswith("spa ") for item in geo.negative_evidence)
