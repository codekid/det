# crm.contacts

Written by DET Scout on 2026-12-29, from a small sample of the data. [source-spec.yaml](source-spec.yaml) has the same facts for programs to read.

## 1. Summary

**What it is for:** Who to invite \| ask \*Jo\* \<b\>or\</b\> \[hidden\], \[hidden\]

**What there is:** 3 fields found in 1 sampled record. The sample can't show how much data there is in total.

## 2. Source and access

**Address:** `https://api.crm.example/contacts`

**Signing in:** send a key in the header `Authorization: Bearer <key>`. The key is not in this report. Get one of your own for the pipeline.

Scout doesn't look for rate limits or terms of use. Check the API's documentation.

## 3. How to get the data

**Request:** `GET https://api.crm.example/contacts`

**Headers:**

- `X-Version`: `2`

**Some days only:** `since` is the first day, written like `2026-01-31T00:00:00+00:00`. There is no last day, so later data can come too.

**Next page:** not found out, see [open questions](#8-open-questions).

**Records:** the answer itself is the list.

**What was sampled:**

| Days | Records | Pages |
| --- | --- | --- |
| 2026-12-18 | 1 | 1 |

## 4. Steps taken

Setting names are Scout's own. Steps that were undone are left out.

1. Marked userId as personal. Why: they said so

## 5. Fields

Names are the API's own. A dot goes into a group, and `[]` into each item of a list. “Always there” only goes by the sample.

| Field | Suggested column | Type | Always there | Personal |
| --- | --- | --- | --- | --- |
| `userId` | `user_id` | whole number | yes | yes |
| `person.name` | `person__name` | text | yes | yes |
| `person.phones[].number` | – | text | yes | maybe |

1 more field left out, because the name has unusual characters or may be data itself.

**What records look like**, with every value replaced: a letter by `a`, a digit by `9`, true or false by `bool`, and personal data by `[redacted:…]` with its kind. An unusual symbol is `*`, and a text with only symbols is `symbols`. Long lists and texts are cut short. Numbers are in quotes only here: the table above has the real types.

- [samples/first.json](samples/first.json): 1 of 1 record in the newest sample

These are only the records. Scout doesn't save the rest of an answer, empty pages or errors.

## 6. Personal data

“Yes” was said by the person who asked for the data. “Maybe” is a guess from names and values. A guess can miss some, so check every field. A group covers all that is in it.

| Field | Kind | Personal | How to protect it |
| --- | --- | --- | --- |
| `userId` | personal data | yes | not decided |
| `person` | name or contact detail | maybe | not decided |
| `person.name` | name or contact detail | yes | not decided |

## 7. What was checked

- The request worked, and gave 1 record in 1 sample.
- The records were saved in tables on the computer of the person who asked, and the tables passed their basic tests.
- Going to the next page was **not** seen to work: only one page came.
- Scout couldn't make SQL that works on the sample, so there is none here.
- **Not checked:** the total number of records, fields that are rare, and how the data changes over time.

## 8. Open questions

- Ask \[hidden\] \# about - limits
- How do you get the next page? The sample was made without a chosen way.
- Who can give the data team a key of its own, and what may that key read?
- 1 field or group may be personal data, but nobody has confirmed it. Which are?
- How should personal data be protected: left out, replaced by a code that still matches, or masked?

## 9. Files

- `README.md`: this page
- `source-spec.yaml`: the request, the fields and the personal data, for programs
- `samples/first.json`: what records look like
- `acceptance.yaml`: checks that a finished pipeline should pass
