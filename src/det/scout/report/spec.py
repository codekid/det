"""The format of ``source-spec.yaml``: how to get the data, in terms any tool can use.

Nothing here may need DET to be understood. The descriptions are published with the JSON Schema,
for engineers who only have the file. After a change, write that again:

    python -m det.scout.report.spec > docs/source-spec.schema.json

docs/scout.md says when ``spec_version`` must change.
"""

from __future__ import annotations

import json
from typing import Annotated, Any, Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

SPEC_VERSION = 1
Unknown = Literal[
    "auth", "requests", "path_values", "query", "dates", "paging", "records", "sample", "fields"
]
Value = str | int | float
JsonType = Literal["string", "integer", "number", "boolean", "object", "array"]


class _Part(BaseModel):
    # Every entry is written, also an empty one, so a misspelled one is a mistake.
    model_config = ConfigDict(extra="forbid")


class Source(_Part):
    name: str = Field(description="The tool and the data, such as github.releases")
    purpose: str | None = Field(
        description="What the data is for, in the words of the person who asked. May name its "
        "owner and how fresh it must be"
    )


class Auth(_Part):
    type: Literal["none", "bearer"] = Field(
        description="none: the API is public. bearer: send the key in the header "
        "Authorization: Bearer <key>. The key itself is never in this file"
    )


class SinglePage(_Part):
    type: Literal["single_page"] = Field(description="One request gets everything")


class LinkHeader(_Part):
    type: Literal["link_header"] = Field(
        description="The response header Link holds the address of the next page, as rel=next"
    )


class NextUrl(_Part):
    type: Literal["next_url"] = Field(description="The answer holds the address of the next page")
    next_at: str = Field(description="Where that address is in the answer, such as links.next")


class Cursor(_Part):
    type: Literal["cursor"] = Field(description="The answer holds a marker for the next page")
    next_at: str = Field(description="Where the marker is in the answer, such as meta.next")
    param: str = Field(description="The query parameter that sends it back")


class Offset(_Part):
    type: Literal["offset"] = Field(description="Skip the records that earlier pages gave")
    offset_param: str = Field(description="The query parameter for how many to skip, from 0")
    size_param: str = Field(description="The query parameter for the page size")
    page_size: int = Field(description="Records per page")
    total_at: str | None = Field(
        description="Where the answer gives the number of records. null: stop at an empty page"
    )


class PageNumber(_Part):
    type: Literal["page_number"] = Field(description="Ask for pages by their number")
    param: str = Field(description="The query parameter for the page number")
    first_page: int = Field(description="The number of the first page")
    total_at: str | None = Field(
        description="Where the answer gives the number of pages. null: stop at an empty page"
    )


Paging = Annotated[
    SinglePage | LinkHeader | NextUrl | Cursor | Offset | PageNumber, Field(discriminator="type")
]


class Dates(_Part):
    start_param: str = Field(description="The query parameter for the first day")
    end_param: str | None = Field(
        description="The query parameter for the day after the last one. null: there is none, so "
        "the API may give everything since the first day"
    )
    format: Literal["date", "date-time"] = Field(
        description="date: 2026-01-31. date-time: 2026-01-31T00:00:00+00:00"
    )


class Request(_Part):
    method: Literal["GET"]
    url: str = Field(description="The address. A name in braces is filled in from path_values")
    path_values: dict[str, str]
    query: dict[str, Value | list[Value]] = Field(
        description="Sent with every request. A list: send the parameter once for each value"
    )
    headers: dict[str, str] = Field(description="Sent with every request")
    dates: Dates | None = Field(
        description="How to ask for some days only. null: not possible, unless unknown names it"
    )
    paging: Paging | None = Field(description="How to get the next page. null: see unknown")


class Records(_Part):
    at: str | None = Field(
        description="Where the list of records is in the answer, such as data.items. null: the "
        "answer is the list"
    )


class Sample(_Part):
    records: int = Field(ge=1, description="How many records the fields were worked out from")
    names_left_out: int = Field(
        ge=0,
        description="How many fields are missing from the list because their name has unusual "
        "characters, or may be data itself, such as an email address",
    )


class SpecField(_Part):
    path: str = Field(
        description="Where it is in a record, under the API's own names. A dot goes into a group, "
        "and [] into each item of a list: lines[].price"
    )
    column: str | None = Field(
        description="A suggested column name. null: it is inside a list, or two fields would get "
        "the same name"
    )
    types: list[JsonType] = Field(
        description="JSON types it had in the sample. More than one: it varied. None: always empty"
    )
    always_present: bool = Field(
        description="Whether every sampled record had it (for a field in a list, every item), and "
        "never as null or blank text. A sample can't show that this is always so"
    )
    unique: bool = Field(
        description="Whether it had another value in every record of a pull, so it may be a key. "
        "false for a list, a group, and anything inside a list"
    )


class Mask(_Part):
    path: str = Field(description="A field, or a group with everything in it")
    category: str = Field(
        description="The kind of personal data, such as direct (a name or contact detail), "
        "online_id, financial, credential or free_text (writing, which can mention anyone). "
        "personal: the person who asked said so"
    )
    rule: Literal["drop", "hash", "mask"] | None = Field(description="null: not decided yet")
    confirmed: bool = Field(
        description="true: the person who asked said that it is personal. false: a guess from "
        "the field's name and what its values look like"
    )


class Transform(_Part):
    file: str = Field(description="An SQL file in this folder")
    makes: str = Field(description="The table that the result of its query is meant for")


class Acceptance(_Part):
    file: str = Field(description="The file in this folder that holds the checks")


class Example(_Part):
    file: str = Field(description="A JSON file in this folder with a list of records")
    page: Literal["first", "middle", "last", "only"] = Field(
        description="Which page they are from. last: the last that was pulled and had records. "
        "only: all came on one page, or it isn't known how they came"
    )
    ended: bool = Field(description="Whether it is known that no page comes after this one")
    shown: int = Field(ge=1, description="How many records the file has, the first of that page")
    of: int = Field(ge=1, description="How many records the page had")


class SourceSpec(_Part):
    """How to get data from one source, as found out by trying it with a small sample."""

    spec_version: Literal[1] = Field(description="Changes only when older readers would go wrong")
    unknown: list[Unknown] = Field(
        description="What wasn't found out. Its entry below is null or incomplete"
    )
    source: Source
    auth: Auth | None = Field(description="How to sign in. null: see unknown")
    requests: list[Request]
    records: Records | None = Field(description="null: see unknown")
    sample: Sample | None = Field(description="What fields and masking go by. null: none yet")
    fields: list[SpecField] = Field(description="What the sample held. Rare fields may be missing")
    masking: list[Mask] = Field(
        description="Fields that may hold personal data. Some may be missing, so check them all"
    )
    examples: list[Example] = Field(
        description="What records look like, with every value replaced: a letter by a, a digit by 9"
    )
    transforms: list[Transform] = Field(
        description="Queries that turn raw records into a clean table. None: Scout couldn't make "
        "one that works on the sample"
    )
    acceptance: Acceptance | None = Field(description="How to check a pipeline. null: none yet")

    @model_validator(mode="after")
    def _says_what_is_missing(self) -> Self:
        missing: dict[Unknown, bool] = {
            "auth": self.auth is None,
            "requests": not self.requests,
            "paging": any(request.paging is None for request in self.requests),
            "records": self.records is None,
            "sample": self.sample is None,
            "fields": not self.fields,
        }
        if wrong := [name for name, gone in missing.items() if gone and name not in self.unknown]:
            raise ValueError(f"unknown must name {', '.join(wrong)}")
        return self


def to_yaml(spec: SourceSpec) -> str:
    return yaml.safe_dump(
        spec.model_dump(),
        sort_keys=False,
        allow_unicode=True,
        width=100,
        default_flow_style=None,  # short lists on one line
    )


def json_schema() -> dict[str, Any]:
    """The published schema.

    Unlike the classes above, it accepts entries it doesn't know, so that a reader with an older
    copy can check a newer file of the same version.
    """

    def open_up(node: Any) -> Any:
        if isinstance(node, dict):
            return {
                key: open_up(value)
                for key, value in node.items()
                if not (key == "additionalProperties" and value is False)
            }
        return [open_up(item) for item in node] if isinstance(node, list) else node

    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        **open_up(SourceSpec.model_json_schema()),
    }


if __name__ == "__main__":
    print(json.dumps(json_schema(), indent=2))
