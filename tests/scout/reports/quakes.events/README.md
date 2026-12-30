# quakes.events

Written by DET Scout on 2026-12-29, from a small sample of the data. [source-spec.yaml](source-spec.yaml) has the same facts for programs to read.

## 1. Summary

**What it is for:** Comparing days

**What there is:** 5 fields found in 20 sampled records. The sample can't show how much data there is in total.

## 2. Source and access

**Address:** `https://quakes.example/{version}/query`

**Signing in:** not needed.

Scout doesn't look for rate limits or terms of use. Check the API's documentation.

## 3. How to get the data

**Request:** `GET https://quakes.example/{version}/query`

**Values in the address:**

- `version`: `v1`

**Query:**

- `format`: `geojson`
- `type`: `quake`, `blast` (send it once for each)

**Some days only:** `starttime` is the first day, written like `2026-01-31`. `endtime` is the day after the last one.

**Next page:** there is none. One request gets everything.

**Records:** the list at `features` in the answer.

**What was sampled:**

| Days | Records | Pages |
| --- | --- | --- |
| 2026-12-18 | 13 | 1 |
| 2026-12-21 to 2026-12-23 | 7 | 1 |

## 4. Steps taken

Setting names are Scout's own. Steps that were undone are left out.

1. Set website to https://quakes.example. Why: from the docs
1. Getting a sample stopped. The API gave no records.
1. Pulled a sample of 13 records from 1 page, 2026-12-18.

## 5. Fields

Names are the API's own. A dot goes into a group, and `[]` into each item of a list. “Always there” only goes by the sample.

| Field | Suggested column | Type | Always there | Personal |
| --- | --- | --- | --- | --- |
| `id` | `id` | text | yes |  |
| `properties.mag` | `properties__mag` | number | yes |  |
| `properties.felt` | `properties__felt` | always empty | no |  |
| `geometry.coordinates` | `geometry__coordinates` | list | yes | maybe |
| `geometry.coordinates[]` | – | number | yes | maybe |

2 more fields left out, because the name has unusual characters or may be data itself.

**What records look like**, with every value replaced: a letter by `a`, a digit by `9`, true or false by `bool`, and personal data by `[redacted:…]` with its kind. An unusual symbol is `*`, and a text with only symbols is `symbols`. Long lists and texts are cut short. Numbers are in quotes only here: the table above has the real types.

- [samples/first.json](samples/first.json): 1 of 7 records in the newest sample

These are only the records. Scout doesn't save the rest of an answer, empty pages or errors.

## 6. Personal data

“Yes” was said by the person who asked for the data. “Maybe” is a guess from names and values. A guess can miss some, so check every field. A group covers all that is in it.

| Field | Kind | Personal | How to protect it |
| --- | --- | --- | --- |
| `geometry` | place or address | maybe | not decided |

## 7. What was checked

- The request worked, and gave 20 records in 2 samples.
- The records were saved in tables on the computer of the person who asked, and the tables passed their basic tests.
- The SQL in `transforms/quakes_events.sql` ran on the sample, and its result passed the checks in `acceptance.yaml`. It was tried on one kind of database, named in the file.
- **Not checked:** the total number of records, fields that are rare, and how the data changes over time.

## 8. Open questions

- 1 field or group may be personal data, but nobody has confirmed it. Which are?
- How should personal data be protected: left out, replaced by a code that still matches, or masked?

## 9. Files

- `README.md`: this page
- `source-spec.yaml`: the request, the fields and the personal data, for programs
- `samples/first.json`: what records look like
- `transforms/quakes_events.sql`: SQL that turns raw records into a table with the columns above
- `acceptance.yaml`: checks that a finished pipeline should pass
