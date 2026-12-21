"""Scoring engine: reference loading, header mapping, matching, PII exclusion, metrics.

All data is synthetic (``*.test`` domains, made-up numbers) and built under ``tmp_path``
because ``*.csv``/``*.xlsx`` are gitignored.
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
import xlsxwriter

from scrape_excel_pipeline.contacts.export import build_clean_contacts_frame
from scrape_excel_pipeline.core.exporter import export_clean_data_formats
from scrape_excel_pipeline.scoring.io import (
    CompanyRecord,
    load_output,
    load_reference,
    map_columns,
    parse_map_overrides,
    read_table,
)
from scrape_excel_pipeline.scoring.match import match_companies
from scrape_excel_pipeline.scoring.metrics import (
    DEFAULT_WEIGHTS,
    classify_reference_emails,
    compute_score,
    parse_weights,
)
from scrape_excel_pipeline.scoring.normalize import normalize_company_name, split_values

PERSONAL_EMAIL = "ravi.k@alpha-infotech.test"
FOREIGN_EMAIL = "alphainfo@freemail.test"

REFERENCE_ROWS: list[list[str]] = [
    ["Company Name", "Website", "Email", "Contact No", "City", "Contact Person"],
    [
        "Alpha Infotech Pvt. Ltd.",
        "https://www.alpha-infotech.test/",
        f"info@alpha-infotech.test; sales@alpha-infotech.test\n{PERSONAL_EMAIL}",
        "+91 98250 00001 / 079 2630 0001",
        "Ahmedabad",
        "Person A",
    ],
    [
        "Beta Solutions Private Limited",
        "beta-solutions.test",
        f"contact@beta-solutions.test, {FOREIGN_EMAIL}",
        "9825000002",
        "Ahmedabad",
        "Person B",
    ],
    [
        "Gamma Softech LLP",
        "",
        "hello@gamma-softech.test",
        "98250 00003",
        "Ahmedabad",
        "",
    ],
]


def contact(company: str, domain: str, kind: str, value: str) -> dict[str, Any]:
    return {
        "canonical_id": f"{domain}|{kind}|{value}",
        "company_name": company,
        "company_domain": domain,
        "website_url": f"https://{domain}/",
        "contact_type": kind,
        "contact_value": value,
        "is_primary": False,
        "confidence": 0.9,
        "it_label": "IT_RELEVANT",
        "it_score": 5,
    }


PERFECT_CONTACTS: list[dict[str, Any]] = [
    contact("Alpha Infotech", "alpha-infotech.test", "email", "info@alpha-infotech.test"),
    contact("Alpha Infotech", "alpha-infotech.test", "email", "sales@alpha-infotech.test"),
    contact("Alpha Infotech", "alpha-infotech.test", "phone", "+919825000001"),
    contact("Alpha Infotech", "alpha-infotech.test", "phone", "+917926300001"),
    contact("Beta Solutions", "beta-solutions.test", "email", "contact@beta-solutions.test"),
    contact("Beta Solutions", "beta-solutions.test", "phone", "+919825000002"),
    contact("Gamma Softech", "gamma-softech.test", "email", "hello@gamma-softech.test"),
    contact("Gamma Softech", "gamma-softech.test", "phone", "+919825000003"),
]


def write_csv(
    path: Path, rows: Sequence[Sequence[str]], delimiter: str = ",", encoding: str = "utf-8-sig"
) -> Path:
    def quote(cell: str) -> str:
        if any(ch in cell for ch in (delimiter, '"', "\n")):
            return '"' + cell.replace('"', '""') + '"'
        return cell

    text = "\r\n".join(delimiter.join(quote(cell) for cell in row) for row in rows) + "\r\n"
    path.write_bytes(text.encode(encoding))
    return path


def write_output(tmp_path: Path, contacts: Sequence[dict[str, Any]], fmt: str = "csv") -> Path:
    """Write our output through the real Gold exporter (formula-safe ``'+91`` phones)."""
    frame = build_clean_contacts_frame(contacts)
    [path] = export_clean_data_formats(frame, tmp_path / "gold", "contacts_catalog", [fmt])
    return path


def reference_file(tmp_path: Path) -> Path:
    return write_csv(tmp_path / "reference.csv", REFERENCE_ROWS)


def score_paths(reference: Path, output: Path, weights: dict[str, float] | None = None) -> Any:
    ref = load_reference(reference)
    ours = load_output(output)
    pairs = match_companies(ref.companies, ours.companies)
    return compute_score(ref.companies, ours.companies, pairs, weights)


# --- loading and header mapping -------------------------------------------------


def test_header_synonyms_map_to_fields() -> None:
    headers = [
        "Company Name",
        "Website URL",
        "E-mail",
        "Contact No",
        "WhatsApp",
        "Location",
        "Industry",
        "Contact Person",
        "Contact Email",
        "Office Phone",
        "Notes",
    ]
    mapping = map_columns(headers)
    assert mapping.fields["company"] == ["Company Name"]
    assert mapping.fields["website"] == ["Website URL"]
    assert mapping.fields["email"] == ["E-mail", "Contact Email"]
    assert mapping.fields["phone"] == ["Contact No", "Office Phone"]
    assert mapping.fields["whatsapp"] == ["WhatsApp"]
    assert mapping.fields["city"] == ["Location"]
    assert mapping.fields["category"] == ["Industry"]
    assert mapping.unmapped == ["Contact Person", "Notes"]


def test_map_overrides_and_errors() -> None:
    overrides = parse_map_overrides(["Notes=email", "Company Name=ignore"])
    mapping = map_columns(["Company Name", "Notes", "Website"], overrides)
    assert mapping.fields["email"] == ["Notes"]
    assert "company" not in mapping.fields
    assert "Company Name" in mapping.unmapped
    with pytest.raises(ValueError, match="Unknown field"):
        parse_map_overrides(["Notes=salary"])
    with pytest.raises(ValueError, match="expected ref_col=field"):
        parse_map_overrides(["Notes"])
    with pytest.raises(ValueError, match="not found"):
        map_columns(["Website"], {"Missing": "email"})


def test_cp1252_semicolon_file(tmp_path: Path) -> None:
    rows = [
        ["Firma", "Web", "Mail"],
        ["Café Systèmes Ltd", "cafe-systemes.test", "info@cafe-systemes.test"],
    ]
    path = write_csv(tmp_path / "ref.csv", rows, delimiter=";", encoding="cp1252")
    with pytest.raises(UnicodeDecodeError):
        path.read_bytes().decode("utf-8")
    table = read_table(path)
    assert table.headers == ["Firma", "Web", "Mail"]
    assert table.rows[0]["Firma"] == "Café Systèmes Ltd"
    ref = load_reference(path, parse_map_overrides(["Firma=company"]))
    [company] = ref.companies
    assert company.root == "cafe-systemes.test"
    assert company.name_norm == "café systèmes"
    assert company.emails == {"info@cafe-systemes.test"}


def test_tab_delimiter_and_multi_value_cells(tmp_path: Path) -> None:
    rows = [
        ["name", "domain", "emails", "mobile"],
        [
            "Delta Labs",
            "delta-labs.test",
            "info@delta-labs.test|support@delta-labs.test",
            "98250 00004 ; 98250 00005",
        ],
    ]
    path = write_csv(tmp_path / "ref.tsv", rows, delimiter="\t")
    [company] = load_reference(path).companies
    assert company.emails == {"info@delta-labs.test", "support@delta-labs.test"}
    assert company.phones == {"+919825000004", "+919825000005"}


def test_split_values_never_splits_websites_on_slash() -> None:
    assert split_values("a@x.test/b@x.test\nc@x.test") == ["a@x.test", "b@x.test", "c@x.test"]
    assert split_values("https://x.test/about", website=True) == ["https://x.test/about"]


def test_reference_rows_are_grouped_per_company(tmp_path: Path) -> None:
    rows = [
        ["company", "website", "email"],
        ["Alpha Infotech", "alpha-infotech.test", "info@alpha-infotech.test"],
        ["Alpha Infotech", "https://www.alpha-infotech.test/contact", "sales@alpha-infotech.test"],
    ]
    [company] = load_reference(write_csv(tmp_path / "ref.csv", rows)).companies
    assert company.emails == {"info@alpha-infotech.test", "sales@alpha-infotech.test"}


def test_xlsx_reference_numeric_phone_cells(tmp_path: Path) -> None:
    path = tmp_path / "ref.xlsx"
    workbook = xlsxwriter.Workbook(str(path))
    sheet = workbook.add_worksheet("Sheet1")
    for col, header in enumerate(["Company", "Website", "Phone"]):
        sheet.write_string(0, col, header)
    sheet.write_string(1, 0, "Alpha Infotech")
    sheet.write_string(1, 1, "alpha-infotech.test")
    sheet.write_number(1, 2, 919825000001)
    workbook.close()
    [company] = load_reference(path).companies
    assert company.phones == {"+919825000001"}


def test_gold_output_long_format_csv_and_xlsx(tmp_path: Path) -> None:
    for fmt in ("csv", "xlsx"):
        loaded = load_output(write_output(tmp_path / fmt, PERFECT_CONTACTS, fmt))
        assert loaded.long_format is True
        by_root = {company.root: company for company in loaded.companies}
        assert set(by_root) == {"alpha-infotech.test", "beta-solutions.test", "gamma-softech.test"}
        # Gold prefixes "+91..." with "'" (CWE-1236); the loader must undo it.
        assert by_root["alpha-infotech.test"].phones == {"+919825000001", "+917926300001"}
        assert by_root["alpha-infotech.test"].category == "it relevant"


def test_reference_without_company_or_website_is_rejected(tmp_path: Path) -> None:
    path = write_csv(tmp_path / "ref.csv", [["notes"], ["x"]])
    with pytest.raises(ValueError, match="no company or website column"):
        load_reference(path)


# --- normalization and matching ----------------------------------------------


def test_company_name_strips_only_legal_suffixes() -> None:
    assert normalize_company_name("Alpha Infotech Pvt. Ltd.") == "alpha infotech"
    assert normalize_company_name("Beta Solutions Private Limited") == "beta solutions"
    assert normalize_company_name("Gamma Technologies LLP") == "gamma technologies"
    assert normalize_company_name("R&D Systems Inc") == "r and d systems"
    assert normalize_company_name("Ltd") == "ltd"


def _company(name: str, root: str = "", city: str = "") -> CompanyRecord:
    return CompanyRecord(
        key=root or name, name=name, name_norm=normalize_company_name(name), root=root, city=city
    )


def test_domain_join_beats_name_and_is_one_to_one() -> None:
    reference = [_company("Alpha Infotech", "alpha-infotech.test")]
    ours = [_company("Alpha Infotech"), _company("Totally Different", "alpha-infotech.test")]
    [pair] = match_companies(reference, ours)
    assert (pair.our_index, pair.method) == (1, "domain")


def test_fuzzy_name_fallback_and_threshold() -> None:
    reference = [_company("Gamma Softech LLP"), _company("Omega Foods")]
    ours = [_company("Gamma Softech", "gamma-softech.test"), _company("Delta Systems", "d.test")]
    pairs = match_companies(reference, ours)
    assert [(p.ref_index, p.our_index, p.method) for p in pairs] == [(0, 0, "name")]


def test_social_website_falls_back_to_name(tmp_path: Path) -> None:
    rows = [["company", "website"], ["Alpha Infotech", "https://facebook.com/alphainfotech"]]
    [company] = load_reference(write_csv(tmp_path / "ref.csv", rows)).companies
    assert company.root == ""
    pairs = match_companies([company], [_company("Alpha Infotech", "alpha-infotech.test")])
    assert pairs[0].method == "name"


def test_same_city_boost_admits_borderline_name() -> None:
    # WRatio("kappa softech", "kappa softek") == 88: below 90 alone, 93 with the city boost.
    reference = [_company("Kappa Softech", city="ahmedabad")]
    far = match_companies(reference, [_company("Kappa Softek", "kappa.test", city="pune")])
    near = match_companies(reference, [_company("Kappa Softek", "kappa.test", city="ahmedabad")])
    assert far == []
    assert [(p.method, p.score) for p in near] == [("name", 93.0)]


def test_near_identical_name_on_different_website_counts_as_wrong_site(tmp_path: Path) -> None:
    rows = [["company", "website", "email"], ["Sigma Web Solutions", "sigma-web.test", ""]]
    reference = write_csv(tmp_path / "ref.csv", rows)
    contacts = [contact("Sigma Web Solution", "sigmaweb.test", "email", "info@sigmaweb.test")]
    result = score_paths(reference, write_output(tmp_path, contacts))
    assert result.counts["matched_by_name"] == 1
    assert result.metrics["website_accuracy"] == 0.0
    [mismatch] = result.misses.website_mismatches
    assert (mismatch["reference_website"], mismatch["our_website"]) == (
        "sigma-web.test",
        "sigmaweb.test",
    )


def test_merely_similar_names_with_different_websites_do_not_match() -> None:
    # WRatio here is >= 90 but < 97: distinct companies on distinct sites stay apart.
    reference = [_company("Kappa Softech Solutions", "kappa-soft.test")]
    ours = [_company("Kappa Softek Solutions", "kappasoftek.test")]  # WRatio 93.3
    assert match_companies(reference, ours) == []


def test_short_or_single_token_names_match_only_when_identical() -> None:
    reference = [_company("Acme"), _company("Zeta Labs")]
    ours = [_company("Acme Infotech", "acme-infotech.test"), _company("Zeta Labs", "zeta.test")]
    pairs = match_companies(reference, ours)
    assert [(p.ref_index, p.our_index) for p in pairs] == [(1, 1)]


def test_name_match_without_our_website_counts_as_website_miss() -> None:
    reference = [_company("Sigma Web Solutions", "sigma-web.test")]
    ours = [_company("Sigma Web Solution")]
    pairs = match_companies(reference, ours)
    result = compute_score(reference, ours, pairs)
    assert result.counts["matched_by_name"] == 1
    assert result.metrics["website_accuracy"] == 0.0
    [mismatch] = result.misses.website_mismatches
    assert (mismatch["reference_website"], mismatch["our_website"]) == ("sigma-web.test", "")


# --- PII fairness and metrics -------------------------------------------------


def test_classify_reference_emails_excludes_personal_and_foreign() -> None:
    split = classify_reference_emails(
        ["info@alpha-infotech.test", PERSONAL_EMAIL, FOREIGN_EMAIL, "not-an-email"],
        {"alpha-infotech.test"},
    )
    assert split.scorable == frozenset({"info@alpha-infotech.test"})
    assert (split.personal, split.foreign, split.invalid) == (1, 1, 1)


def test_perfect_match_scores_100(tmp_path: Path) -> None:
    result = score_paths(reference_file(tmp_path), write_output(tmp_path, PERFECT_CONTACTS))
    assert result.score == 100.0
    assert result.counts["matched"] == 3
    assert result.counts["matched_by_name"] == 1  # Gamma has no reference website
    assert result.metrics["email"]["f1"] == 1.0
    assert result.metrics["phone"]["f1"] == 1.0
    assert result.counts["reference_personal_emails_excluded"] == 1
    assert result.counts["reference_foreign_emails_excluded"] == 1
    assert result.misses.missed_emails == []


def test_empty_output_scores_zero(tmp_path: Path) -> None:
    result = score_paths(reference_file(tmp_path), write_output(tmp_path, []))
    assert result.metrics["coverage"] == 0.0
    assert result.score == 0.0
    assert len(result.misses.unmatched_reference) == 3
    flat = repr(result.misses)
    assert PERSONAL_EMAIL not in flat and FOREIGN_EMAIL not in flat


def test_partial_output_precision_recall(tmp_path: Path) -> None:
    contacts = [
        contact("Alpha Infotech", "alpha-infotech.test", "email", "info@alpha-infotech.test"),
        contact("Alpha Infotech", "alpha-infotech.test", "email", "careers@alpha-infotech.test"),
        contact("Alpha Infotech", "alpha-infotech.test", "phone", "+919825000001"),
        contact("Zeta Corp", "zeta-corp.test", "email", "info@zeta-corp.test"),
    ]
    result = score_paths(reference_file(tmp_path), write_output(tmp_path, contacts))
    email = result.metrics["email"]
    assert (email["tp"], email["fp"], email["fn"]) == (1, 1, 1)
    assert email["precision"] == 0.5 and email["recall"] == 0.5
    assert result.metrics["coverage"] == pytest.approx(1 / 3)
    assert result.counts["extras_unverified"] == 1
    assert [row["email"] for row in result.misses.missed_emails] == ["sales@alpha-infotech.test"]
    assert result.misses.extra_companies[0]["status"] == "unverified"
    assert 0 < result.score < 100
    flat = repr(result.misses)
    assert PERSONAL_EMAIL not in flat and FOREIGN_EMAIL not in flat


def test_weights_renormalize_when_reference_lacks_field(tmp_path: Path) -> None:
    rows = [[row[0], row[1], row[3]] for row in REFERENCE_ROWS]  # no email column
    reference = write_csv(tmp_path / "ref.csv", rows)
    result = score_paths(reference, write_output(tmp_path, PERFECT_CONTACTS))
    assert result.components["email_f1"] is None
    assert "email_f1" not in result.weights_used
    assert sum(result.weights_used.values()) == 80
    assert result.score == 100.0
    assert any("renormalized" in note for note in result.notes)


def test_weight_overrides_change_composite(tmp_path: Path) -> None:
    contacts = PERFECT_CONTACTS[:4]  # Alpha only: coverage 1/3, perfect fields
    reference, output = reference_file(tmp_path), write_output(tmp_path, contacts)
    default = score_paths(reference, output)
    coverage_only = score_paths(
        reference,
        output,
        parse_weights(["email_f1=0,phone_f1=0", "website=0", "validity=0", "duplicates=0"]),
    )
    assert coverage_only.score == pytest.approx(100 / 3, abs=0.01)
    assert default.score > coverage_only.score


def test_parse_weights_validation() -> None:
    assert parse_weights([]) == DEFAULT_WEIGHTS
    assert parse_weights(["coverage=50"])["coverage"] == 50.0
    for bad in (["speed=1"], ["coverage=abc"], ["coverage=-1"], ["coverage"]):
        with pytest.raises(ValueError):
            parse_weights(bad)
    with pytest.raises(ValueError, match="> 0"):
        parse_weights([",".join(f"{key}=0" for key in DEFAULT_WEIGHTS)])


def test_validity_and_duplicates_on_wide_output(tmp_path: Path) -> None:
    rows = [
        ["company", "website", "email", "phone"],
        [
            "Alpha Infotech",
            "alpha-infotech.test",
            "info@alpha-infotech.test; INFO@alpha-infotech.test",
            "12345",
        ],
    ]
    output = write_csv(tmp_path / "ours.csv", rows)
    result = score_paths(reference_file(tmp_path), output)
    assert result.counts["our_duplicate_values"] == 1
    assert result.metrics["duplicate_rate"] == pytest.approx(1 / 3)
    assert result.counts["our_invalid_values"] == 1
    assert result.metrics["validity"] == pytest.approx(0.5)


# --- our-side PII policy, free-mail domains, cross-site pairs ----------------------

OUR_PERSONAL_EMAIL = "ravi.k@alpha-infotech.test"
OUR_FREE_MAIL = "alphainfotech@gmail.com"


def _wide_output(tmp_path: Path, extra: str = "") -> Path:
    rows = [
        ["Company", "Website", "Email", "Phone"],
        [
            "Alpha Infotech",
            "https://alpha-infotech.test/",
            f"info@alpha-infotech.test; {OUR_PERSONAL_EMAIL}; {OUR_FREE_MAIL}{extra}",
            "+91 98250 00001",
        ],
    ]
    return write_csv(tmp_path / "ours_wide.csv", rows)


def test_our_emails_get_the_pii_policy(tmp_path: Path) -> None:
    rows = [["company", "website", "email"], ["Alpha Infotech", "alpha-infotech.test", ""]]
    reference = write_csv(tmp_path / "ref.csv", rows)
    result = score_paths(reference, _wide_output(tmp_path, "; bad@"))
    assert result.counts["our_emails_excluded_by_policy"] == 2
    # Malformed values are not hidden by the policy: they still lower validity.
    assert result.counts["our_emails"] == 2
    assert result.counts["our_invalid_values"] == 1
    # The reference has no email for Alpha: only kept values are unverified.
    assert result.counts["unverified_emails"] == 2
    written = repr(result.misses) + repr(result.as_dict())
    assert OUR_PERSONAL_EMAIL not in written
    assert OUR_FREE_MAIL not in written


def test_our_excluded_emails_never_count_as_false_positives(tmp_path: Path) -> None:
    rows = [
        ["company", "website", "email"],
        ["Alpha Infotech", "alpha-infotech.test", "info@alpha-infotech.test"],
    ]
    reference = write_csv(tmp_path / "ref.csv", rows)
    result = score_paths(reference, _wide_output(tmp_path))
    assert (result.metrics["email"]["tp"], result.metrics["email"]["fp"]) == (1, 0)
    assert result.misses.unverified_values == []


@pytest.mark.parametrize(
    ("email", "website"),
    [
        ("info@gmail.com", ""),
        ("contact@yahoo.co.in", ""),
        ("sales@hotmail.co.uk", "delta-tech.test"),
        ("info@proton.me", "delta-tech.test"),
        ("hello@rediffmail.com", ""),
    ],
)
def test_reference_free_mail_is_excluded(tmp_path: Path, email: str, website: str) -> None:
    rows = [["company", "website", "email"], ["Delta Tech Systems", website, email]]
    reference = write_csv(tmp_path / "ref.csv", rows)
    contacts = [contact("Delta Tech Systems", "delta-tech.test", "email", "info@delta-tech.test")]
    result = score_paths(reference, write_output(tmp_path, contacts))
    assert result.counts["reference_free_mail_emails_excluded"] == 1
    assert result.counts["reference_role_emails"] == 0
    assert result.counts["reference_foreign_emails_excluded"] == 0
    assert result.components["email_f1"] is None
    assert email not in repr(result.misses)


def test_classify_reference_emails_free_mail_without_roots() -> None:
    split = classify_reference_emails(["info@gmail.com", "info@zoho.com"], set())
    assert split.free_mail == 1
    assert split.scorable == frozenset({"info@zoho.com"})


def test_cross_site_pair_values_are_unverified(tmp_path: Path) -> None:
    rows = [
        ["company", "website", "email", "phone"],
        ["Sigma Web Solutions", "sigma-web.test", "info@sigma-web.test", "9825000011"],
        ["Alpha Infotech", "alpha-infotech.test", "info@alpha-infotech.test", "9825000001"],
    ]
    reference = write_csv(tmp_path / "ref.csv", rows)
    contacts = [
        contact("Sigma Web Solution", "sigmaweb.test", "email", "info@sigmaweb.test"),
        contact("Sigma Web Solution", "sigmaweb.test", "phone", "+919825000099"),
        contact("Alpha Infotech", "alpha-infotech.test", "email", "info@alpha-infotech.test"),
        contact("Alpha Infotech", "alpha-infotech.test", "phone", "+919825000001"),
    ]
    result = score_paths(reference, write_output(tmp_path, contacts))
    assert result.counts["cross_site_pairs"] == 1
    assert result.metrics["website_accuracy"] == 0.5
    for name in ("email", "phone"):
        data = result.metrics[name]
        assert (data["tp"], data["fp"], data["fn"]) == (1, 0, 0)
    assert result.counts["unverified_emails"] == 1
    assert result.counts["unverified_phones"] == 1
    assert result.misses.missed_emails == []
    assert result.misses.missed_phones == []
    assert result.misses.unverified_values == []
    assert len(result.misses.website_mismatches) == 1
