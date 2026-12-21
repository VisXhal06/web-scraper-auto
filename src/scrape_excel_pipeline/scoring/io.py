"""Load reference and pipeline-output files into per-company records.

The reference file's columns are unknown in advance; headers are mapped to scoring
fields by normalized-header synonyms, with explicit ``ref_col=field`` overrides.
Our contacts Gold output (one row per contact: ``contact_type``/``contact_value``)
is detected and grouped per company domain.
"""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from scrape_excel_pipeline.scoring.normalize import (
    clean_cell,
    email_exclusion_reason,
    is_valid_email,
    normalize_company_name,
    normalize_email,
    normalize_label,
    normalize_phone,
    split_values,
    website_root,
)

FIELDS: tuple[str, ...] = (
    "company",
    "website",
    "email",
    "phone",
    "whatsapp",
    "city",
    "category",
)

# Exact normalized-header synonyms per field.
HEADER_SYNONYMS: dict[str, frozenset[str]] = {
    "company": frozenset(
        {
            "company",
            "company_name",
            "companyname",
            "name",
            "business",
            "business_name",
            "organisation",
            "organization",
            "organisation_name",
            "organization_name",
            "firm",
            "firm_name",
        }
    ),
    "website": frozenset(
        {
            "website",
            "website_url",
            "company_website",
            "url",
            "site",
            "domain",
            "company_domain",
            "web",
            "web_site",
            "homepage",
        }
    ),
    "email": frozenset(
        {"email", "e_mail", "mail", "email_id", "emails", "email_address", "mail_id"}
    ),
    "phone": frozenset(
        {
            "phone",
            "phones",
            "mobile",
            "mobile_no",
            "mobile_number",
            "contact",
            "contact_no",
            "contact_number",
            "phone_number",
            "phone_no",
            "tel",
            "telephone",
            "landline",
        }
    ),
    "whatsapp": frozenset({"whatsapp", "whatsapp_no", "whatsapp_number", "wa"}),
    "city": frozenset({"city", "location", "address", "town", "district"}),
    "category": frozenset(
        {"category", "industry", "type", "it_label", "sector", "business_type", "niche"}
    ),
}

# Token fallback for headers like "Contact Email" or "Office Phone". Checked in this
# order so "contact_email" maps to email. Ambiguous tokens ("contact", "name") are
# exact-match only, so "contact_person" is never treated as a phone column.
_TOKEN_FALLBACK: tuple[tuple[str, frozenset[str]], ...] = (
    ("email", frozenset({"email", "emails", "mail"})),
    ("whatsapp", frozenset({"whatsapp"})),
    ("phone", frozenset({"phone", "phones", "mobile", "tel", "telephone", "landline"})),
    ("website", frozenset({"website", "url", "domain", "homepage"})),
    ("city", frozenset({"city", "address", "location"})),
    ("category", frozenset({"category", "industry"})),
)
_PERSON_TOKENS = frozenset({"person", "owner", "designation", "founder", "director", "ceo"})

_HEADER_NORM_RE = re.compile(r"[^0-9a-z]+")
_SNIFF_DELIMITERS = ",;\t"
_LONG_FORMAT_COLUMNS = ("contact_type", "contact_value")
_XLSX_SUFFIXES = frozenset({".xlsx", ".xlsm", ".xls", ".xlsb", ".ods"})


def normalize_header(header: str) -> str:
    text = str(header or "").casefold().replace("e-mail", "email")
    return _HEADER_NORM_RE.sub("_", text).strip("_")


@dataclass(frozen=True)
class Table:
    headers: list[str]
    rows: list[dict[str, str]]


@dataclass(frozen=True)
class ColumnMapping:
    fields: dict[str, list[str]]
    unmapped: list[str]

    def has(self, field_name: str) -> bool:
        return bool(self.fields.get(field_name))


@dataclass
class CompanyRecord:
    """One company with normalized value sets. ``key`` is the join key."""

    key: str
    name: str = ""
    name_norm: str = ""
    root: str = ""
    city: str = ""
    category: str = ""
    emails: set[str] = field(default_factory=set)
    phones: set[str] = field(default_factory=set)
    invalid_emails: int = 0
    # Our side only: well-formed emails dropped by the PII/free-mail policy on load.
    # Counted here, never stored in ``emails``.
    excluded_emails: int = 0
    invalid_phones: int = 0
    value_rows: int = 0
    duplicate_values: int = 0


@dataclass(frozen=True)
class LoadedSide:
    companies: list[CompanyRecord]
    mapping: ColumnMapping
    rows: int
    long_format: bool = False


def _decode(data: bytes) -> str:
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            return data.decode(encoding)
        except UnicodeDecodeError:
            continue
    return data.decode("latin-1")


def _sniff_delimiter(text: str, suffix: str) -> str:
    if suffix == ".tsv":
        return "\t"
    sample = text[:8192]
    try:
        return csv.Sniffer().sniff(sample, delimiters=_SNIFF_DELIMITERS).delimiter
    except csv.Error:
        first = sample.splitlines()[0] if sample else ""
        counts = {delim: first.count(delim) for delim in _SNIFF_DELIMITERS}
        best = max(counts, key=lambda delim: counts[delim])
        return best if counts[best] else ","


def _dedupe_headers(headers: Sequence[str]) -> list[str]:
    seen: dict[str, int] = {}
    out: list[str] = []
    for index, raw in enumerate(headers):
        name = clean_cell(raw) or f"column_{index + 1}"
        count = seen.get(name, 0) + 1
        seen[name] = count
        out.append(name if count == 1 else f"{name}_{count}")
    return out


def _read_csv(path: Path) -> Table:
    text = _decode(path.read_bytes())
    delimiter = _sniff_delimiter(text, path.suffix.lower())
    reader = csv.reader(io.StringIO(text, newline=""), delimiter=delimiter)
    raw_rows = [row for row in reader if any(cell.strip() for cell in row)]
    if not raw_rows:
        return Table(headers=[], rows=[])
    headers = _dedupe_headers(raw_rows[0])
    rows: list[dict[str, str]] = []
    for raw in raw_rows[1:]:
        cells = list(raw) + [""] * (len(headers) - len(raw))
        rows.append({header: cells[i] for i, header in enumerate(headers)})
    return Table(headers=headers, rows=rows)


def _read_xlsx(path: Path) -> Table:
    import fastexcel

    reader = fastexcel.read_excel(str(path))
    names = list(reader.sheet_names)
    if not names:
        return Table(headers=[], rows=[])
    selected = "Clean_Data" if "Clean_Data" in names else names[0]
    sheet = reader.load_sheet(selected, dtypes="string")
    frame = sheet.to_polars()
    headers = _dedupe_headers(frame.columns)
    rows: list[dict[str, str]] = []
    for record in frame.iter_rows():
        values = ["" if cell is None else str(cell) for cell in record]
        if any(value.strip() for value in values):
            rows.append(dict(zip(headers, values, strict=True)))
    return Table(headers=headers, rows=rows)


def read_table(path: Path) -> Table:
    """Read a CSV/TSV (utf-8-sig, cp1252 fallback, sniffed delimiter) or spreadsheet."""
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(f"File not found: {source}")
    if source.suffix.lower() in _XLSX_SUFFIXES:
        return _read_xlsx(source)
    return _read_csv(source)


def parse_map_overrides(items: Iterable[str]) -> dict[str, str]:
    """Parse ``ref_col=field`` items. ``field`` may be ``ignore`` to drop a column."""
    overrides: dict[str, str] = {}
    for item in items:
        for part in str(item).split(","):
            if not part.strip():
                continue
            column, sep, target = part.partition("=")
            column, target = column.strip(), target.strip().casefold()
            if not sep or not column or not target:
                raise ValueError(f"Invalid --map {part!r}; expected ref_col=field")
            if target not in FIELDS and target != "ignore":
                raise ValueError(
                    f"Unknown field {target!r} in --map; choose from {', '.join(FIELDS)}, ignore"
                )
            overrides[column] = target
    return overrides


def _auto_field(header: str) -> str | None:
    norm = normalize_header(header)
    if not norm:
        return None
    for name in FIELDS:
        if norm in HEADER_SYNONYMS[name]:
            return name
    tokens = set(norm.split("_"))
    if tokens & _PERSON_TOKENS:
        return None
    for name, fallback in _TOKEN_FALLBACK:
        if tokens & fallback:
            return name
    return None


def map_columns(
    headers: Sequence[str], overrides: Mapping[str, str] | None = None
) -> ColumnMapping:
    """Map headers to fields. Overrides match the header exactly or by normalized form."""
    overrides = dict(overrides or {})
    norm_overrides = {normalize_header(key): value for key, value in overrides.items()}
    fields: dict[str, list[str]] = {name: [] for name in FIELDS}
    unmapped: list[str] = []
    used_overrides: set[str] = set()
    for header in headers:
        target: str | None
        if header in overrides:
            target = overrides[header]
            used_overrides.add(normalize_header(header))
        elif normalize_header(header) in norm_overrides:
            target = norm_overrides[normalize_header(header)]
            used_overrides.add(normalize_header(header))
        else:
            target = _auto_field(header)
        if target is None or target == "ignore":
            unmapped.append(header)
            continue
        fields[target].append(header)
    missing = sorted(set(norm_overrides) - used_overrides)
    if missing:
        raise ValueError(f"--map column(s) not found in file: {', '.join(missing)}")
    return ColumnMapping(fields={k: v for k, v in fields.items() if v}, unmapped=unmapped)


def _company_key(root: str, name_norm: str, index: int) -> str:
    if root:
        return f"root:{root}"
    if name_norm:
        return f"name:{name_norm}"
    return f"row:{index}"


def _first(row: Mapping[str, str], columns: Sequence[str]) -> str:
    for column in columns:
        value = clean_cell(row.get(column))
        if value:
            return value
    return ""


def _add_email(record: CompanyRecord, raw: str, *, apply_policy: bool = False) -> None:
    value = normalize_email(raw)
    if not value:
        return
    if (
        apply_policy
        and is_valid_email(value)
        and email_exclusion_reason(value, {record.root}) is not None
    ):
        record.excluded_emails += 1
        return
    record.value_rows += 1
    if value in record.emails:
        record.duplicate_values += 1
    record.emails.add(value)


def _add_phone(record: CompanyRecord, raw: str, region: str) -> None:
    if not clean_cell(raw):
        return
    record.value_rows += 1
    value = normalize_phone(raw, region)
    if value is None:
        record.invalid_phones += 1
        return
    if value in record.phones:
        record.duplicate_values += 1
    record.phones.add(value)


def _get_record(
    by_key: dict[str, CompanyRecord], root: str, name: str, index: int
) -> CompanyRecord:
    name_norm = normalize_company_name(name)
    key = _company_key(root, name_norm, index)
    record = by_key.get(key)
    if record is None:
        record = CompanyRecord(key=key, name=name, name_norm=name_norm, root=root)
        by_key[key] = record
    elif not record.name and name:
        record.name, record.name_norm = name, name_norm
    return record


def _wide_companies(
    table: Table, mapping: ColumnMapping, region: str, *, apply_email_policy: bool = False
) -> list[CompanyRecord]:
    cols = mapping.fields
    by_key: dict[str, CompanyRecord] = {}
    for index, row in enumerate(table.rows):
        name = _first(row, cols.get("company", []))
        root = ""
        for column in cols.get("website", []):
            for candidate in split_values(row.get(column, ""), website=True):
                root = website_root(candidate)
                if root:
                    break
            if root:
                break
        record = _get_record(by_key, root, name, index)
        if not record.city:
            record.city = normalize_label(_first(row, cols.get("city", [])))
        if not record.category:
            record.category = normalize_label(_first(row, cols.get("category", [])))
        for column in cols.get("email", []):
            for value in split_values(row.get(column, "")):
                _add_email(record, value, apply_policy=apply_email_policy)
        for field_name in ("phone", "whatsapp"):
            for column in cols.get(field_name, []):
                for value in split_values(row.get(column, "")):
                    _add_phone(record, value, region)
    return list(by_key.values())


def _long_companies(table: Table, region: str) -> list[CompanyRecord]:
    by_norm = {normalize_header(h): h for h in table.headers}
    type_col = by_norm["contact_type"]
    value_col = by_norm["contact_value"]
    name_col = by_norm.get("company_name") or by_norm.get("company") or ""
    site_cols = [by_norm[c] for c in ("company_domain", "website_url", "website") if c in by_norm]
    label_col = by_norm.get("it_label") or by_norm.get("category") or ""
    city_col = by_norm.get("city") or ""
    by_key: dict[str, CompanyRecord] = {}
    for index, row in enumerate(table.rows):
        name = clean_cell(row.get(name_col)) if name_col else ""
        root = ""
        for column in site_cols:
            root = website_root(row.get(column))
            if root:
                break
        record = _get_record(by_key, root, name, index)
        if label_col and not record.category:
            record.category = normalize_label(row.get(label_col))
        if city_col and not record.city:
            record.city = normalize_label(row.get(city_col))
        contact_type = clean_cell(row.get(type_col)).casefold()
        value = row.get(value_col, "")
        if contact_type == "email":
            _add_email(record, value, apply_policy=True)
        elif contact_type in {"phone", "whatsapp"}:
            _add_phone(record, value, region)
    return list(by_key.values())


def is_long_format(headers: Sequence[str]) -> bool:
    normalized = {normalize_header(h) for h in headers}
    return all(col in normalized for col in _LONG_FORMAT_COLUMNS)


def load_reference(
    path: Path, overrides: Mapping[str, str] | None = None, region: str = "IN"
) -> LoadedSide:
    table = read_table(path)
    mapping = map_columns(table.headers, overrides)
    if not mapping.has("company") and not mapping.has("website"):
        raise ValueError(
            "Reference has no company or website column; use --map <column>=company "
            "or --map <column>=website"
        )
    return LoadedSide(_wide_companies(table, mapping, region), mapping, len(table.rows))


def load_output(path: Path, region: str = "IN") -> LoadedSide:
    """Load our Gold output (long contacts format) or any wide company table.

    Our emails go through the same PII/free-mail policy as reference emails; excluded
    ones are only counted (``CompanyRecord.excluded_emails``), never kept.
    """
    table = read_table(path)
    if is_long_format(table.headers):
        mapping = map_columns(table.headers)
        return LoadedSide(_long_companies(table, region), mapping, len(table.rows), True)
    mapping = map_columns(table.headers)
    if not mapping.has("company") and not mapping.has("website"):
        raise ValueError("Output file has no company or website column")
    companies = _wide_companies(table, mapping, region, apply_email_policy=True)
    return LoadedSide(companies, mapping, len(table.rows))
