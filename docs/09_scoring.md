# 09 - Scoring output against a reference file

`scrape-tool score` compares our contacts output with a reference file of known-good
companies for a niche. The score shows how close extraction is to the reference, so
extractor changes can be measured instead of guessed.

Runtime cost is zero: deterministic Python only, offline, no LLM calls.

Code: `src/scrape_excel_pipeline/scoring/` (`io.py` load and map, `normalize.py`,
`match.py`, `metrics.py`, `report.py`, `runner.py`).

## 1. Drop the reference file

Put the reference under `data/reference/<name>.csv` (or `.xlsx`). `data/` is gitignored.
Never commit a reference file, and never copy its rows into tests or docs. It holds
real company data.

Accepted input:

- CSV or TSV. Encoding is UTF-8 (a BOM is fine) with a cp1252 fallback. The delimiter
  (`,`, `;` or tab) is sniffed.
- XLSX. The `Clean_Data` sheet is used when present, otherwise the first sheet. All
  cells are read as text, so phone numbers do not turn into floats.
- One row per company, any column names. Several rows for the same company are merged.
- A cell may hold several values separated by `,` `;` `|` `/` or newlines. Website cells
  are never split on `/`.
- A single leading `'` (added by formula-safe exports) is removed from every cell.

## 2. Column mapping

Headers are normalized (lowercase, non-alphanumerics to `_`) and mapped by synonyms:

| field      | exact header synonyms (examples)                                   |
|------------|--------------------------------------------------------------------|
| `company`  | company, company_name, name, business, organisation/organization, firm |
| `website`  | website, website_url, url, site, domain, web, homepage            |
| `email`    | email, e-mail, mail, email_id, email_address                      |
| `phone`    | phone, mobile, contact, contact_no, phone_number, tel, telephone  |
| `whatsapp` | whatsapp, whatsapp_no                                             |
| `city`     | city, location, address, town                                     |
| `category` | category, industry, type, it_label, sector                        |

A header that is not an exact synonym is matched by its tokens, checked in the order
email, whatsapp, phone, website, city, category. So `Contact Email` maps to email and
`Office Phone` to phone. Ambiguous words (`contact`, `name`) only match exactly, and
headers with `person`, `owner`, `designation`, `founder`, `director` or `ceo` are never
auto-mapped. `Contact Person` therefore stays unmapped.

Override with `--map "<column>=<field>"` (repeatable). Use `=ignore` to drop a column.
Unmapped columns are listed on the console and in the JSON/Markdown report (header
names only, never values). The reference needs at least a company or a website column.

WhatsApp numbers are folded into phones on both sides. Our Gold has only `email` and
`phone` contact types.

## 3. Our output

`--output` takes the contacts Gold file (`data/gold/contacts/contacts_catalog.csv` or
`.xlsx`). Gold has one row per contact (`contact_type`, `contact_value`). Rows are
grouped per company by the registrable root of `company_domain`/`website_url`.
`it_label` becomes the category. Any other wide table (one row per company) is mapped
with the same synonyms as the reference.

Gold only lists companies with at least one clean contact. A crawled company with no
contacts counts as not found.

## 4. Normalization and matching

- Website: registrable root via `contacts/normalize.py` (`www.acme.co.in/x` ->
  `acme.co.in`). Social, directory and site-builder hosts (Facebook, JustDial, ...)
  count as no website.
- Email: lowercased, `mailto:` and brackets stripped.
- Phone: E.164 via `phonenumbers` with `--region` (default `IN`). Bare digits longer
  than 10 without a leading `0` are tried with a `+` first (`919825000001`).
- Company name: lowercased, `&` -> `and`, punctuation removed. Only trailing legal
  suffixes are stripped (`pvt ltd`, `private limited`, `ltd`, `limited`, `llp`, `llc`,
  `inc`, `opc`, `plc`, `gmbh`, `corp`). Words such as `solutions` or `technologies` are
  kept because they tell companies apart.

Matching is one-to-one and greedy by best score; ties break on file order.

1. Equal website roots always match first.
2. Otherwise companies are compared by RapidFuzz `WRatio` on the normalized names.
3. When both sides have a city and one equals or contains the other, the name score
   gets +5 before the threshold check. Gold has no city, so the boost only applies to
   wide outputs that carry one.
4. A pair needs a (boosted) name score >= 90 when either side has no website.
5. When both sides have websites but the roots differ, the name must be near-identical
   (>= 97). Such a **cross-site pair** counts as "right company, wrong site": it is
   a website-accuracy miss, but its emails and phones are **unverified** (neither
   false positives nor false negatives, excluded from email/phone precision and
   recall, no `Missed_*` rows). The count is reported as `cross_site_pairs`. Merely
   similar names on different sites stay unmatched.
6. Short or single-token names (under 6 characters or one word, e.g. `acme`) match only
   when the normalized names are identical, so `acme` never pairs with `acme infotech`.

## 5. PII fairness

The pipeline keeps only role mailboxes on the company's own domain (see
[06_contacts_and_pii.md](06_contacts_and_pii.md)). Emails on **both sides** go through
`scoring/normalize.py::email_exclusion_reason`, checked in this order:

1. **Free-mail domain** (reason `free_mail_domain`): `gmail.com`, `googlemail.com`,
   `yahoo.*`, `ymail.com`, `rocketmail.com`, `outlook.*`, `hotmail.*`, `live.*`,
   `msn.com`, `rediffmail.com`, `icloud.com`, `me.com`, `mac.com`,
   `protonmail.com`/`.ch`, `proton.me`, `pm.me`, `zohomail.com`/`.in`, `aol.com`
   (`zoho.com` is not on the list; businesses host mail there). This applies even
   when there is no website root to compare against.
2. The contacts policy (`contacts/policy.py::email_drop_reason`) against the own
   roots: personal (`firstname@`, `f.lastname@`) and foreign-domain emails are
   excluded. For the reference, the own roots are the reference website root plus
   the matched company's root (a cross-site match never lends its root). For our
   output, it is the company's own root. Without any root, only the role-mailbox
   check is applied.

- Reference exclusions are only counted: `reference_personal_emails_excluded`,
  `reference_foreign_emails_excluded`, `reference_free_mail_emails_excluded`.
- Our exclusions are dropped when the output is loaded and only counted as
  `our_emails_excluded_by_policy`. They are never false positives, never in
  validity/duplicate counts, and never written to `Unverified_Values` or anywhere
  else (a wide output table can carry personal emails).
- No excluded value ever reaches the console, JSON, Markdown or the Misses workbook.
- Malformed emails (either side) are not hidden by the policy: malformed reference
  emails are counted and skipped, malformed values of ours lower validity.
  Invalid reference phones are counted and skipped.

## 6. Metrics

| metric | meaning |
|--------|---------|
| coverage | matched reference companies / reference companies |
| website_accuracy | matched pairs with a reference website whose roots are equal. Domain-joined pairs are always equal; it drops for name-matched pairs where we have no usable website or a different one (cross-site pairs) |
| email P/R/F1 | set comparison per matched company, micro-averaged over all matched companies |
| phone P/R/F1 | same, on E.164 phones (WhatsApp included) |
| city_agreement | equal or contained city on pairs where both sides have one; n/a otherwise |
| label_agreement | only when reference labels are `IT_RELEVANT`/`NON_IT`/`UNCERTAIN`; n/a otherwise |
| validity | share of our values that are well-formed (email shape, valid E.164) |
| duplicate_rate | repeated (company, value) entries / all our value entries |
| extras_unverified | our companies not in the reference. They are unverified, not wrong |
| fill rates | share of companies with a value, per field, for both sides |

Precision is computed only over matched companies where the reference has at least one
value for that field. If the reference has no email for a company, our emails for it are
counted as `unverified_emails`, not as false positives. A gap in the reference is not
evidence that our value is wrong. Our values on cross-site pairs are counted the same
way (`unverified_emails`, `unverified_phones`).

## 7. Composite score (0-100)

```
score = 100 * sum(weight_k * component_k) / sum(weight_k)   over available components
```

| component  | default weight | value |
|------------|---------------:|-------|
| coverage   | 35 | coverage |
| email_f1   | 20 | email F1 |
| phone_f1   | 20 | phone F1 |
| website    | 10 | website_accuracy |
| validity   | 10 | validity |
| duplicates |  5 | 1 - duplicate_rate |

- Override with `--weights key=value` (repeatable or comma-separated). Weights must be
  finite and >= 0, and at least one must be > 0.
- When the reference lacks a field entirely (for example no scorable role emails), that
  component is dropped and the weights are renormalized. The report says so in its
  notes. The same happens when matched companies have no reference values for a field,
  or our output has no values for validity/duplicates.
- If no reference company matches, the score is 0. Validity and duplicate points
  alone cannot pass a gate.

## 8. CLI

```powershell
uv run scrape-tool score --reference data/reference/it_ahmedabad.csv `
    --output data/gold/contacts/contacts_catalog.csv
uv run scrape-tool score --reference data/reference/it_ahmedabad.xlsx `
    --output data/gold/contacts/contacts_catalog.xlsx `
    --map "Firm Name=company" --map "Reach Us=phone" --region IN `
    --weights coverage=40,email_f1=25 --min-score 60
```

| flag | meaning |
|------|---------|
| `--reference PATH` | Reference CSV/TSV/XLSX (required) |
| `--output PATH` | Our Gold CSV/XLSX or any wide company table (required) |
| `--map col=field` | Column override (repeatable); fields: company, website, email, phone, whatsapp, city, category, ignore |
| `--region XX` | Default phone region (default `IN`) |
| `--weights k=v` | Weight override; keys: coverage, email_f1, phone_f1, website, validity, duplicates |
| `--min-score N` | Exit 1 when the score is below N (0-100), for CI regression checks |
| `--report-dir DIR` | Report root (default `<DATA_DIR>/scores`) |

The exit code is 0 on success. It is 1 on bad input, an unknown `--map`/`--weights`
key, or a score below `--min-score`. The reports are still written in that last case.

## 9. Reading the report

Each run writes `data/scores/<YYYYMMDDTHHMMSSZ>-<reference name>/`:

- `score.json`: score, components, weights used, metrics, counts, fill rates, column
  mapping, unmapped columns, notes. It holds no reference values.
- `score.md`: the same as a Markdown summary.
- `misses.xlsx`: a formula-safe workbook. It **contains reference values** (role
  emails, phones, websites), so keep it under `data/` and never commit or share it.
  Tabs:
  - `Missed_Emails` and `Missed_Phones`: reference values we did not find, per matched
    company.
  - `Unverified_Values`: our values that are not in the reference, for companies where
    the reference has values (never cross-site pairs, never values excluded by the
    PII/free-mail policy).
  - `Website_Mismatch`: name-matched pairs where we have no usable website or a
    different one (cross-site pairs).
  - `Unmatched_Reference`: reference companies we never found, with their role emails
    and phones.
  - `Extra_Companies`: our companies that are not in the reference.

The workbook uses the shared Excel writer, so every string cell follows the CWE-1236
rules in AGENTS.md.

## 10. The redesign loop

1. Run the pipeline (`scrape-tool find ...` or `scrape-tool contacts ...`).
2. Score: `scrape-tool score --reference data/reference/<name>.csv --output <gold>`.
3. Inspect `misses.xlsx`:
   - `Unmatched_Reference`: discovery or catalog gaps (search queries, directory
     filters, dropped domains).
   - `Missed_Emails` and `Missed_Phones`: extractor gaps on pages we did fetch.
   - `Website_Mismatch` and `Extra_Companies`: missing or wrong website for a company
     (a wrong domain makes the company look unmatched).
4. For an extractor gap, save the failing page as an anonymized fixture under
   `tests/fixtures/contacts/`. Replace the company name, domain, emails and phones with
   synthetic `*.test` values that keep the same markup shape. Add it to the manifest
   and write a failing test.
5. Fix the extractor (`contacts/extract.py`) until the test passes. Run all gates.
6. Re-run and re-score. Keep the change only if the score goes up and no other metric
   regresses. Then set `--min-score` in CI to the new floor.
