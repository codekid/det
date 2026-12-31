# shop.products

Written by DET Scout on 2026-12-29, from a small sample of the data. [source-spec.yaml](source-spec.yaml) has the same facts for programs to read.

## 1. Summary

**What it is for:** Stock levels for the weekly buying meeting. The shop team owns it.

**What there is:** 3 fields found in 60 sampled records. The sample can't show how much data there is in total.

## 2. Source and access

**Address:** `https://api.shop.example/products`

**Signing in:** not needed.

Scout doesn't look for rate limits or terms of use. Check the API's documentation.

## 3. How to get the data

**Request:** `GET https://api.shop.example/products`

**Query:**

- `select`: `id,title,stock`

**Some days only:** not set up, so every request asks for everything.

**Next page:** `skip` is how many records to skip, from 0. `limit` is the page size: 30 was used. The number of records is in the answer, at `total`.

**Records:** the list at `products` in the answer.

**What was sampled:**

| Days | Records | Pages |
| --- | --- | --- |
| not limited to days | 60 | 2 |

## 4. Steps taken

Setting names are Scout's own. Steps that were undone are left out.

1. Set website to https://api.shop.example. Why: from the docs
1. Set records\_at to products (worked out by the AI). Why: seen in the answer
1. Pulled a sample of 60 records from 2 pages. There may be more.

## 5. Fields

Names are the API's own. A dot goes into a group, and `[]` into each item of a list. “Always there” only goes by the sample.

| Field | Suggested column | Type | Always there | Personal |
| --- | --- | --- | --- | --- |
| `id` | `id` | whole number | yes |  |
| `title` | `title` | text | yes |  |
| `stock` | `stock` | whole number | no |  |

**What records look like**, with every value replaced: a letter by `a`, a digit by `9`, true or false by `bool`, and personal data by `[redacted:…]` with its kind. An unusual symbol is `*`, and a text with only symbols is `symbols`. Long lists and texts are cut short. Numbers are in quotes only here: the table above has the real types.

- [samples/first.json](samples/first.json): 3 of 30 records of the first page
- [samples/last.json](samples/last.json): 3 of 30 records of the last page

These are only the records. Scout doesn't save the rest of an answer, empty pages or errors.

## 6. Personal data

No field was marked as personal. That is only a guess, so check them all.

## 7. What was checked

- The request worked, and gave 60 records in 1 sample.
- The records were saved in tables on the computer of the person who asked, and the tables passed their basic tests.
- Going to the next page worked.
- The SQL in `transforms/shop_products.sql` ran on the sample, and its result passed the checks in `acceptance.yaml`. It was tried on one kind of database, named in the file.
- **Not checked:** the total number of records, fields that are rare, and how the data changes over time.

## 8. Open questions

- Does the stock change during the day?

## 9. Files

- `README.md`: this page
- `CHANGELOG.md`: what changed since the first report
- `source-spec.yaml`: the request, the fields and the personal data, for programs
- `samples/first.json`: what records look like
- `samples/last.json`: what records look like
- `transforms/shop_products.sql`: SQL that turns raw records into a table with the columns above
- `acceptance.yaml`: checks that a finished pipeline should pass
