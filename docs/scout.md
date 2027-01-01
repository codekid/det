# DET Scout

**Status:** in progress. `det-scout` can set up a source (`scout_start`, `scout_set`,
`scout_undo`, `scout_status`), look at an API's answer (`scout_inspect`, `scout_preview`), pull a
sample (`scout_pull`), show it (`scout_sample`), start over (`scout_reset`) and write a first
report (`scout_report`). Work is tracked in the
[DET Scout epic (#172)](https://github.com/codekid/det/issues/172) and the
"DET Scout" GitHub Project.

DET Scout lets a **non-technical user** explore a new REST/JSON source from inside
Cursor, Claude Desktop, or Claude Code, get real data in a **sandbox**, and produce a
**scouting report** that their data team can build a production pipeline from — on
whatever stack the team runs. The user does the discovery; the team skips it.

Scout never runs production. Production extract, load, scheduling, monitoring, and
schema changes stay with the data team.

## Purpose

| Who | Gets |
| --- | --- |
| Business user | Self-serve access to a source the data team has no time for yet: guided setup, data in a sandbox, CSV/query access |
| Data team | A complete, stack-neutral spec: requests, auth, pagination, fields, masking, transforms, sample payloads, acceptance checks |

Non-goals for v1: claude.ai web or mobile (remote MCP), user-facing scheduling,
user-facing schema-change handling, non-REST sources (they get a partial report).

## Packaging

- Extra: `det-elt[scout]` = `det-elt[mcp,duckdb,dbt,scaffold]` plus `dlt`, whose HTTP
  client `RestApiSource` uses. BigQuery sandbox users install `det-elt[scout,bigquery]`.
- Entry point: `det-scout = "det.scout.server:main"` (separate MCP server).
- Code: `src/det/scout/`.

`det-mcp` stays read-only for engineers. `det-scout` is a different server with a
different policy (see [Safety](#safety)), so the existing `AGENTS.md` rules and
trajectory evals stay valid.

```
src/det/scout/
  server.py        # MCP server: tools, prompt, progress, elicitation
  session.py       # one session per source: state, workspace paths
  workspace.py     # Scout's own DET project, ~/DET Scout
  project/         # dbt project and macros installed there
  secret_names.py  # which secrets a run may get, and masking them
  sample.py        # scout_sample and scout_reset; _sample.py reads the samples
  explain.py       # dbt errors, on top of det.runtime.explain
  run.py           # plans and pulls in a separate process with a chosen environment
  plan.py          # what one pull will do; shown, approved and enforced
  tools.py         # what each tool does
  marks.py         # what the person said is personal data; mark_tool.py is scout_mark
  settings.py      # the choices scout_set takes, in plain names
  yaml_edit.py     # change YAML values, leave other lines alone
  journal.py       # append-only journal of steps and decisions
  sandbox.py       # sandbox targets (DuckDB / BigQuery) + guard, and what an approval covers
  confirm.py       # elicitation confirm -> create/claim/consume approval
  config.py        # scout.yaml loading, precedence, locks
  page.py          # one-time browser page for clients without forms
  secrets_page.py  # one-time localhost page -> keychain/file backend
  connect.py       # scout_connect_secret: when to open it, and what it says
  errors.py        # error code -> plain explanation + fix
  templates/       # known APIs (YAML + recorded responses)
  report/          # spec.py, build.py, transform.py, render.py, write.py
  _leaks.py        # keeps personal values from the samples out of the report
  _fields.py       # describes the fields in the samples, for the report
  _pages.py        # example records for the report, as shapes
  prompts/scout.md # conversation guide
```

## Workspace

Scout always works in its own DET project, `~/DET Scout/`. It never works inside another
DET project, and ignores `DET_PROJECT_ROOT` and the current folder. Scouting is for new
sources, so it rarely needs a team's config, and this way it has no reason to edit it.

- Pipeline YAML, plugins, schemas, and dbt models go into the workspace's normal folders.
  Scout installs the dbt project and macros the generated models need, and updates them
  when DET is upgraded.
- Sandbox lake, DuckDB file, journal, run log, and approvals live under
  `.det/scout/<provider>.<source>/`.
- Reports live under `scout/<provider>.<source>/`, and are shared with the data team from
  there.
- `.det/scout/` gets its own `.gitignore`, because sandbox data is unmasked.
- Scout marks the folder as its own (`.det-scout`), and refuses to use a `~/DET Scout` that
  it didn't create (`scout_folder_in_use`).
- Scout refuses to start a session whose folders overlap the lake the user's environment
  points at (`scout_workspace_in_lake`).

### Runs

Each pull and its dbt build run in a separate process (`run.py`). DET and dbt read several
settings straight from the process environment, so Scout builds that environment itself:

- a short list of system variables (`PATH`, `HOME`, proxies, certificates);
- the sandbox's lake and database, a local Iceberg catalog, and no pipeline locks;
- the source's credential, which the run asks for by name, and no other secret.

A run always uses the current plugin code, reports each step as it finishes, and stops with
everything it started when it is cancelled or the server exits. Only one runs at a time
(`scout_busy`), because all sessions share the workspace's dbt project. Only `filesystem`
and `iceberg` destinations are allowed (`scout_target_not_sandbox`), because the others
write outside the sandbox. A schema must be in the workspace's `schemas/` (`scout_schema_path`).

A pipeline names its own credential and its own host, and the AI can edit both. So the
confirmation shows both, and the approval covers them plus a digest of the pipeline, plugin
code and dbt SQL in the workspace. Any edit after the answer and before dbt starts stops the run
(`scout_plan_changed`), and a run gets only the credential that was shown.
Keys are removed again before dbt runs. Logins in `~/.netrc`, which Python would send by itself,
are never used.

The host is known only for a `RestApiSource` that just sets options. DET sends its key to
that host only, also when the API returns a next-page link to another one. For other plugins
the form says that the source can contact any website.

Secrets come from the user's environment, Keychain, or a secrets file. With the `file`
backend, `DET_SECRETS_FILE` must be an absolute path: Scout doesn't read a team project's
`.env.secrets`.

### Errors

The AI has to fix a failed run without seeing source data (`det.runtime.explain`, shared with
`det-mcp`). Scout uses this for every source, whatever its tier, because nobody has reviewed
the tier of a new one. It gets the step,
the error type, and:

- **plugin errors:** the file, line, and code that failed, and the types of its variables;
- **schema errors:** the field, the rule, and the type and masked shape of the value that
  arrived (`9,999.99`), or only its PII category if the field is tagged;
- **API errors:** the HTTP status;
- **dbt errors:** the model and the SQL that failed.

A message written by a plugin or library can quote a record, so it is passed on only when its
kind is known to be safe. Field names are passed on unless they look like data, such as an
email address used as a key, even if the schema declares them, because Scout drafts the schema
from the data. That check is a best guess: `jane_doe` looks like a field name.

Run receipts in Scout's project do show declared names as they are, so a status tool (#147)
must not return a receipt's `error_message`.

The full text is in `run.log`, for a person to read, with secrets masked but source data
unmasked. No tool returns it, and errors don't mention it. An AI client that can read local
files could still open it, or the sandbox itself, so Scout's instructions must tell it not to
(#148).

## User journey

| Step | User sees | Scout does |
| --- | --- | --- |
| 1. Describe | "What data do you need, from which tool, and why?" | Match a template or read the API docs; journal purpose, owner, freshness |
| 2. Connect | "Click to securely add your key" | `scout_connect_secret` page; the AI only hears whether a key is saved |
| 3. Explore | "30 releases per page. Here are the fields." | `api_probe_dry_run`, `onboard_dry_run`; apply suggested overrides |
| 4. Shape | "Keep these fields? This looks like an email — hide it?" | Naming, flattening, field selection, PII categories; each journaled with a reason |
| 5. Pull | Confirm form: "Pull Dec 1–7 into your sandbox (~3 pages)" | Confirm → approval → onboard chain into the sandbox, with progress |
| 6. Check | "216 rows, all checks passed. Want to see some?" | `onboarding_status`, dbt tests, masked samples |
| 7. Report | "Your scouting report is ready" | Render, final masking pass, open the folder |
| 8. Revise | "The team asked whether you need closed issues" | Reopen session, change, re-render with a changelog entry |

The AI's guide through these steps is `src/det/scout/prompts/scout.md`. `det-scout` offers it as
the MCP prompt `scout`, which the person picks in their app. It ships in the package, so it works
outside a DET checkout. The server's short instructions hold the main rules for a chat that starts
without it. The guide says what this version can't do yet: leave out a field unless the API can (step 4).
Update it when a tool is added; a test checks that it names every tool, and no others.

If a step can't be fixed (unsupported API, a key that never works), `scout_report` with `incomplete`
writes a **partial report** marked "Discovery incomplete" with everything learned.

## Tools

Every tool returns plain-language `message` and `next_step` plus structured data.

| Tool | Writes | Confirmation | Built on |
| --- | --- | --- | --- |
| `scout_start(source, purpose)` | Session folder, new source's files | — | new |
| `scout_templates(query)` | — | — | template catalog |
| `scout_connect_secret(source)` | Keychain / file + journal | The page itself | `runtime/secrets.py` |
| `scout_secret_status(name)` | — | — | `secret_status` |
| `scout_inspect(source, path?, query?)` | — | Once per website, and per key sent there | the request of `api_probe_dry_run` |
| `scout_preview(source, first_day?, last_day?)` | — | Once per website, and per key sent there | the page and schema draft of `onboard_dry_run` |
| `scout_set(source, settings, reason, decided_by)` | Scout's own config + journal | — (undoable) | scaffolders |
| `scout_pull(source, first_day?, last_day?, pages?)` | Sandbox + journal | Elicitation | onboard chain |
| `scout_status(source?)` | — | — | saved settings, journal, `secret_status` |
| `scout_sample(source, first_day?, last_day?, fields?, real_values?, records?)` | — | Before real values of a field are shown | raw answers, DET's masking |
| `scout_report(source, open_questions?, incomplete?, team_asked?)` | Report folder + journal | Elicitation | `report/` |
| `scout_mark(source, reason, personal?, not_personal?)` | Scout's own config + journal | Before a field stops being hidden | DET's personal-data tags |
| `scout_undo(source, step)` | Config + journal | Only if it would take a personal-data mark away | journal |
| `scout_reset(source)` | Deletes the source's samples and what was made from them + journal | Elicitation | new |
| `scout_settings()` | User settings | — | `config.py` |
| `scout_doctor()` | — | — | checks below |

`scout_set` takes plain names and saves them under DET's own: `website` (`base_url`), `path`,
`path_values` (`path_params`), `query` (`params`), `headers`, `key_name` (`auth_env`),
`records_at` (`record_path`), `paging` (`paginator`), `max_pages`, `date_filter`
(`interval_params`), `field_names` (`bronze.naming.style`).
`field_names: original` also stops DET from splitting nested groups into columns, because it
can't do that for a name such as `+1` or `ownerLogin`. `paging` takes the details its kind needs, such as the parameter names,
and is refused if a pull couldn't use it. A parameter or header that looks like it holds a key
is refused too: this goes by its name, so it can't catch every key. An error about
`key_name` never repeats the value, which could be a real key.

`scout_inspect` sends one request and follows no redirect. It returns field names, types and shapes
(`aaaa@aaaaaaa.aaa`), never values, and suggests `records_at` and `paging`. What one answer can't
show, such as the name of the page parameter, it says to look up instead of guessing. An error
answer is shown the same way, so the AI sees which fields it has but not its text.
`scout_preview` fetches the first page with the saved settings, and lists the fields a pull would
save, which may be personal, and the tables. Neither saves anything, and both run in the separate
process, but never load the source's plugin: they read its text, refuse one with code of its own, and use
its settings only. They give up after 90 seconds.

The AI picks the website, so a mistake could lead anywhere, and could give a key to a stranger.
Both tools therefore ask the person before Scout first contacts a website (`may_contact`), in the
same form or browser page as a pull. If the source has a key, one question covers both. A yes to a
website alone is not a yes to sending a key there. The yes is kept in memory for each project, so
A yes lasts until Scout restarts. A pull always asks its own question.

The question warns if the website's name leads to a private address, or if Scout couldn't look it
up. That takes a DNS lookup before the answer, and the name could lead elsewhere later. Internal
names aren't refused, because people may want to explore their own company's APIs. Private
addresses written as numbers are refused before asking.

A yes covers one website, so a preview or a pull follows a redirect or a next-page link only on the
same one (or from `http` to `https` there), with or without a key. Otherwise a pull stops
with `http_other_host`, and a preview says that the data has moved, as `scout_inspect` does.

"No, cancel" is the first answer in every question, in case an app picks the first one by itself.

`scout_pull` gets a **sample**: `pages` at most, 3 unless told otherwise, and at least 2 so that the
paging settings are tried too. It stops there quietly. In production a pull with more pages than
`max_pages` fails, because missing data could go unnoticed. `pages` is therefore not saved: the
config goes to the data team. The question, the approval, the answer and the journal all give the
number, and the answer says whether there may be more. A source with code of its own decides for
itself how much to get, and the question says so. The drafted schema keeps the personal-data marks
that `scout_preview` showed. If the pull stops, the answer says at which step and what to do, and
the journal records it.

**Samples add up while the setup stays the same**, so that a person can pull a few days from
different times and see how the data changes. The fields are worked out again from every kept
sample, and the tables are built again from all of them, so a new, missing or empty field or
another type doesn't stop a pull. Three things replace a sample instead: days that
overlap it, settings that can change the API's answer (all but `max_pages` and `field_names`), and any new
sample of a source whose `date_filter` has no `end`, or that has none. Without an end, the API may
send everything since the first day, so even days far apart can overlap. The question says which it will be, and the approval names the samples.

The old schema, dbt models, tables and bronze files are set aside in the session's `before` folder
during a pull. They are deleted only when the new ones have passed their tests, and are put back
if the pull fails, or at the next pull if Scout itself was stopped. Because the schema is worked
out again, edits made to it by hand in `~/DET Scout` are lost at the next pull.

What was replaced is deleted once the new sample is in place, or at the next pull if that was cut
off. A failed or cut-off pull is in the journal, with the receipts DET wrote for it. A rebuild
loads every kept sample again, and each load has a receipt, so adding up the rows in receipts
counts some twice. Each sample's own count is in `samples.json`.

Two things to know:
- **A source's own code runs before the question.** Scout loads it, without any keys, to learn
  which key and website to name. Scout never writes such code: someone put it in the project.
- **Scout can't tell two accounts apart.** Saving another account's key under the same name adds
  its samples to those of the first. Use another name for the key: that starts over.

`scout_sample` shows pulled records, 10 unless told otherwise and 200 at most, taken in turn from
each sample. It stops earlier if the answer would get too long for an AI app, and says how many
records it left out. It contacts no website. The process that reads the samples gets
the key only to hide it, in case the API repeated it, and not at all if the source has code of its
own; such a source shows shapes only. Scout takes no SQL from the AI, because renaming a column
in SQL gets around masking.

- **Values are shown as shapes** (`aaa 99`), as DET does for any source without a privacy tier.
  `real_values` names fields to show as they are. The person is asked first, once for each field
  until Scout restarts or the source is reset, because the marks for personal data are only a guess: they come
  from a field's name and from what its values look like.
- **Fields marked as personal are never shown**, nor are saved keys. In a field that was agreed to,
  text that looks like an email address, phone number, card number or IP address stays hidden.
- **With two or more samples it says what differs**, from every record of those it shows: fields missing from some
  samples, sometimes empty, or of another type. It reads the raw answers for this, not the tables,
  which have one type for each field: there, a price that became text is text in every sample.
  A changed type, or many fields gone and new at once, is called a possible break. The data team
  decides whether that needs a new `wire_version`; Scout never changes it.
- **Samples made with other settings** than the saved ones can't be read, because the records may be
  in another place.

**Free text is marked too** (`free_text`), but only by Scout, not in drafts DET makes elsewhere. It
can mention anyone, so its real values are never shown until the person says that it isn't personal.
A whole field counts if:

- its name ends in a word such as review, comment, message, body, note or feedback, also with "text"
  after it, and it holds text;
- or most of its values have six words or more. A few values that keep coming back are choices, such as
  "Ships in 2 weeks", but a record that was pulled again counts once. Chinese, Japanese and Thai are
  counted by characters.

It is a guess. A harmless product description gets the mark, and short writing under another name doesn't.

`scout_mark` saves what the person said about personal data, in
`configs/personal/<provider>/<name>.yaml`: `true` for a field that is, `false` for one that isn't.
It's kept apart from Scout's guesses, which every pull makes again, so it survives a pull and a
reset. The preview, the pull, `scout_sample` and the spec all correct the guesses with it.

- **Hiding more needs no question. Hiding less does**, also when `scout_undo` would take a mark
  back. A field that loses its mark still isn't shown: real values need their own yes.
- **A group covers all fields in it.** Clearing one field of a marked group leaves the rest hidden.
- **Any new choice makes Scout forget** which real values the person had agreed to for that source.
- **A name that fits no field** is saved all the same, because the first question comes before the
  first sample. The next preview or sample says so.
- The question names what is hidden inside a group too, as far as Scout knows it.
- If the file can't be read, nothing is shown or pulled (`scout_marks_file`). As with the journal,
  an AI that can edit files could change it.

`scout_reset` deletes a source's raw and bronze data, DuckDB file, run log, drafted schema and dbt
models, after a yes. In the dbt files that all sources share, only this source's part goes. The
settings, journal, approvals and receipts stay. The list of samples is emptied first, so if a reset
is cut off, asking for it again finishes it, and no half-deleted sample is ever shown.

After a no, every tool tells the AI not to press for a yes. An app that closes the question by itself
looks the same to Scout.

`scout_status` doesn't use `onboarding_status`, which loads the source's plugin. The AI can edit
that code, so it only runs in the separate process that plans or pulls. The status shows the
latest ten journal entries, and tells "not chosen yet" (left out) from "none" (`null`).

## Client support matrix

Recorded in spike #140 (PR #177), and tried again with MCP 2 and Scout's own confirmation in #192
(December 2026, `tests/mcp/scout_spike/`).

| Client | Form elicitation | Progress notifications | Notes |
|---|---|---|---|
| Cursor | ✅ Native form card | ✅ Live step messages shown | Protocol 2025-11-25. Non-null primitive defaults only (`str = ""` not `str \| None = None`). A tick box came back off in a test that asked for it to be ticked; a yes-or-no choice worked |
| Claude Desktop | ❌ Not for a local server | ❌ Not supported | Protocol 2025-11-25, no form capability declared. The browser page works |
| Claude Code | ✅ Native form | ✅ Live step message + percentage | Protocol 2026-07-28: the form is answered in a second call |

**Design rules from this spike:**

1. **Always put critical status in the tool's return value.** Progress and elicitation are enhancements, not requirements. Claude Desktop needs neither.
2. **Elicitation schema constraint.** Only primitive types with non-null defaults. `Optional[str] = None` → `"default": null` → Cursor rejects. Keep the question to three lines, most important first: Claude Code hid the rest of a six-line one ("+3"). For a yes or no, use a required choice with no default, not a tick box, which is easy to submit without ticking.
3. **Fallback confirm page is required** for Claude Desktop. The model must never be asked to "reply yes in chat".
4. **Catch `MCPError -32601`** (`METHOD_NOT_FOUND`), not just `NotImplementedError`, for clients that don't implement elicitation.
5. **Two ways to ask.** On protocol 2026-07-28 a tool can't wait for a form: it returns the
   question (`InputRequiredResult`) and the client calls it again with the answer. `confirm.py`
   handles both. Each question has a one-time ticket tied to the plan that was shown, so a
   repeated call can't start a second pull (`scout_confirm_expired`).
6. **Progress gating.** `report_progress` silently no-ops when the client sends no `progressToken`. Always include status in the final return.

## Safety

- **Writes only through UI confirmation.** `confirm.py` works out the plan (`plan_pull`, in
  a separate process without secrets), then shows it in plain words in an MCP elicitation
  form. On accept it builds the canonical argv (`sandbox.pull_argv`), calls
  `create_approval(..., approved_by="<user>@scout")`, then claims, runs, and consumes it. Any
  other answer writes nothing. Planning does load the plugin, so code at the top of a plugin
  file runs before the answer, without any keys. As with the CLI, a failed run leaves its approval `claimed`.
  The command is `scout-pull`, so `det onboard` can't use the approval against the user's own
  database. Two things need no confirmation: starting a session, which only creates folders
  and setup files, and config changes in Scout's own project, which are journaled and can be
  undone. The form makes sure a person is asked. It can't stop an AI that controls the
  computer, or a client set to answer forms by itself.
- **Fallback** for clients without elicitation (Claude Desktop): a one-time localhost page
  (`page.py`). Never "reply yes in chat" — the model can type that. Scout opens the page
  itself and never tells the model its address, which holds a random token, because the
  model could otherwise answer it. The page takes one answer, closes after two minutes
  (`scout_confirm_timeout`), and refuses answers sent from other websites.
- **Sandbox guard.** Every write target (lake roots, DuckDB file, BigQuery
  project/dataset) must be the session's confirmed sandbox, else
  `scout_target_not_sandbox`. The target is in the approval `plan_digest`, so an
  approval cannot be pointed elsewhere. Before each approval and pull, Scout refuses any
  link in the folders it writes to. dbt uses the profile in the installed
  package, because one in the project could be edited to name another database. Iceberg
  table properties that move a table's files are refused, also on a table that already exists. A plugin is code and could still write
  anywhere the user can: the guard stops mistakes, not hostile code.
- **Where keys are.** `det-scout` looks in the Keychain on macOS and in `~/DET Scout/.env.secrets`
  elsewhere, as well as in its environment, unless `DET_SECRETS_BACKEND` says otherwise.
- **Secrets never reach the model.** `scout_connect_secret` opens a one-time page (`secrets_page.py`)
  where the person enters, replaces or removes a key. It goes from there to the key store, and the model only
  hears whether one was saved.
  - Always the page, also in apps with forms, because an answer in a form passes through the app.
  - The page is built like the fallback page: a random address the model never gets, for this computer
    only, and closed to other websites. It works once, for ten minutes, and the tool doesn't wait for it,
    because an app would give up first. `scout_status` says how it went (`key_page`).
  - The tool takes the source and not the name of a key. The AI could still save another name with `scout_set`,
    so the page names the key and warns before one is replaced.
  - Scout only changes the key store when the person presses a button, never by itself.
  - Before a key is saved, the page sends it to the website once, so that a refused key doesn't replace a good
    one. The page names the website, and pressing the button is the yes to use the key there until Scout
    restarts. If the check fails, the person can try again or save the key anyway. An API that answers without
    looking at the key passes too. A source with code of its own isn't checked, because that code could
    contact any website.
  - Scout reads a saved key only to use it, not to see whether there is one, so a look or a pull makes the Mac
    ask once. A report needs the key several times, to keep it out of the files. Scout remembers it in memory
    for that, until the report is written or declined, or for ten minutes after its question. It never sends the
    remembered key, and reads it again if the saved one was changed meanwhile, by any program. As before, each
    key that was read stays in Scout's memory until it stops, to hide it in answers and logs.
  - Removing a key takes a second press. It deletes the key from the key store, but doesn't cancel it at the
    provider, and the page says so.
  - The key goes to the `security` tool on its input, never on a command line, where other programs could
    see it. That limits a key to 1,500 characters.
  - Names in the Keychain are shared with other DET projects, so the page says when a key would be replaced or
    removed. It looks again when the button is pressed.
  - If a website sends the saved key back, not even its shape is shown. Two exceptions: a sample from before
    the key was replaced can show the old one's shape, until `scout_reset` deletes it, and so can a source with
    code of its own, because its process never gets the key to compare with.
  - A new key needs a new yes: the one on the page, or else Scout asks before it first sends the key. A yes to a question
    from before the key was saved doesn't count.
  - A key in the app's own environment wins over a saved one, so no page is opened then.
- **What this doesn't stop.** An AI that controls the browser or the screen could see the page, and one that can
  read files could read a secrets file. When the Mac asks whether `security` may use a key, **Always Allow lets
  other programs, including an AI with a terminal, read it without asking**. Scout can't block that button.
  Replacing or removing the key takes the permission away again. Scout doesn't rely on Touch ID, because an
  organization may not allow it.
- **No production commands.** Scout never runs `det migrate`, prune, Airflow, or
  writes to the project lake or to any other DET project.
- Approvals stay audit and intent-binding, not authorization.

## Journal

`.det/scout/<provider>.<source>/journal.jsonl`, one entry per action:

```json
{"seq": 7, "at": "2026-12-22T15:04:11Z", "kind": "naming",
 "summary": "Kept original field names",
 "reason": "reactions.+1 and reactions.-1 collide under snake_case",
 "changes": [
   {"file": "configs/pipelines/github/releases.yaml",
    "before": {"bronze.naming.style": "snake_case"},
    "after":  {"bronze.naming.style": "identity"},
    "created": {}, "original": "name: github.releases\n...", "result": "9f2c..."}],
 "by": "user", "approval": null, "receipts": [], "undoes": null, "replaces": null}
```

`changes` has one item per file, so a decision that touches a pipeline and its schema is one
entry and one undo. `before` / `after` map config paths in `file` to values. A path missing from one side did
not exist there. Dots inside a field name are escaped (`properties.a\.b`). `created` lists
the parent sections the change had to start, so undo leaves no trace of them. Values JSON can't
hold exactly (dates, numeric keys) are stored as `{"$yaml": "..."}`. `original` is the file
before the change and `result` a hash of it afterwards: if nobody edited the file since,
undo restores the original text exactly; otherwise it reverts only these values.

Kinds: `purpose`, `template`, `connect`, `sandbox`, `inspect`, `request`, `pagination`,
`record_path`, `naming`, `flatten`, `field_keep`, `field_drop`, `pii`, `type`,
`transform`, `pull`, `test`, `error`, `fix`, `revision`, `report`.

Pull entries must name their approval id and run receipts (`write_receipt`, as paths in
the sandbox lake), or give a reason why there are none, so counts and timings come from records, not the model.

`scout_undo` reverts the last `scout_set` using `before`, and repeating it steps further
back. It names the change to undo (`can_undo` in every answer), so repeating a call whose answer
got lost can't undo a second one (`scout_undo_step`). It appends an entry whose `undoes` is the reverted `seq`; nothing is ever removed.
If a change to several files fails part-way and one can't be put back, a second entry lists
only the files still changed, and its `replaces` is the `seq` of the first. Readers skip
replaced entries.
It stops with `scout_undo_conflict` if the value was edited outside Scout in between.

## Scouting report

```
scout/<provider>.<source>/
  README.md              # human spec
  source-spec.yaml       # machine-readable spec (JSON Schema, versioned)
  transforms/<name>.sql  # SQL: raw table -> cleaned table
  samples/*.json         # records of the first, a middle and the last page, as shapes
  acceptance.yaml        # record counts, unique key, non-null columns
  CHANGELOG.md           # revisions after team feedback
  appendix/det/          # reference implementation: YAML, plugin, schema, dbt, commands
```

The main body is **stack-neutral**: no bronze/silver/`record_path` vocabulary.
DET artifacts live only in `appendix/det/`.

README sections:

1. Summary — what, who asked, purpose, freshness, priority
2. Source and access — API, docs, endpoints, auth type, scopes, how to obtain a credential, rate limits
3. How the data was extracted — request, pagination, date window, record location, volume seen
4. Steps taken — rendered from the journal, in order, each with reason and effect
5. Field reference — source path, column, type, nullable, kept/dropped, PII rule
6. Masking policy — field, category, rule (drop / hash / mask)
7. Validation — tests, counts, checklist, sandbox location
8. Open questions and known issues
9. Appendix

Only prose sections (purpose, open questions) are model-written. Everything else is
rendered from the journal, config, and receipts.

`source-spec.yaml` (`spec_version: 1`) blocks: `source`, `auth`, `requests[]`,
`records`, `fields[]`, `transforms[]`, `masking[]`, `acceptance`. The JSON Schema is
published in `docs/` for other stacks' tooling, as [source-spec.schema.json](source-spec.schema.json).

`scout_report` writes all but the appendix, which comes later. It needs a finished setup and a sample made with the current settings, and contacts no
website. `report/render.py` writes the page, `report/write.py` asks and saves.

- **The person is asked first**, and the yes is saved as an approval (`scout-report`) that names the
  exact files. If anything changed since the question, such as a mark, nothing is written.
- **A file someone edited is only replaced after the question says so.** If nothing changed,
  nothing is asked or written.
- **The page holds no value from a record.** Free text (the purpose, reasons, open questions) goes
  through patterns: saved keys, email addresses, phone and card numbers become `[hidden]`. They
  can't find a name, or every phone number, so the person is asked to read the page first. In the
  request only keys and email addresses are hidden, because a long number can be an id it needs.
  `_leaks.py` checks every file at the end (below).
- **The open questions are kept** for the next report, unless new ones are given. Scout's question
  then says how many will be gone and names the first, and the reply names them all. If a whole report
  keeps those of an incomplete one, the reply asks to go through them.
- **Steps that were undone are left out**, and Scout adds what it knows is open to the questions.
- **How to protect personal data is left to the data team**, as an open question.

`tests/scout/reports/` holds the reports of three made-up sources, so a change to the wording shows
in review.

**The SQL and the checks** (`report/transform.py`) are made from the spec alone:

- **The SQL is only written if it works.** The worker runs it on each sample, in a DuckDB database in
  memory, and the result must pass the checks. Otherwise the page says that there is none.
- **It uses the standard `json_value` and `json_query`.** DuckDB needs two macros for that, which the
  file names. On BigQuery it needs small changes, such as `float64` for `double precision`: the file
  lists the ones it needs. They were tried by hand, because Scout itself only runs DuckDB. No other
  database was tried.
- **Lists stay JSON.** A field that is sometimes a list or group and sometimes not, or that would share
  a column name with another, is left out and named at the top.
- **Personal data isn't protected in it**, only pointed out: that is for the data team to decide.
- **`unique` is a guess:** a field that never repeated within a pull and is named like a key of this
  source, such as `id`. `customer_id` in `shop.orders` doesn't count.
- **A record count is only given for a sample where Scout saw the last of several pages.** One page
  proves nothing, and neither does paging set by hand to start later or stop earlier, or a source's
  own code. If Scout skips records by the page size, they must add up to the API's own total, or all
  pages with records must be full. Samples from before Scout saved this have no count.
- **There are no spot checks**, because those would put real values in the report.

**The example records** (`_pages.py`) show what the API sends, without its values:

- **Every value becomes a shape** (`aaa 99`), also of fields the person agreed to show in the chat.
  Personal fields become `[redacted:…]`. Unusual symbols become `*`, because `★★★` or `$$$` can be the
  value itself, and a value of symbols only becomes `symbols`. A name that may be data is hidden.
- **Shapes still tell** how long a short text is, and that a value is true or false, empty or null.
- **They come from the newest sample:** up to 3 records of each page, and 5 items of each list.
- **"Last" is the last page that was pulled.** The page only calls it the last there is if Scout knows.
- **There are only records.** Scout doesn't save the rest of an answer, empty pages or errors. A
  source with its own code gets one file, because Scout can't tell its pages apart.

`report/spec.py` defines the format and `report/build.py` fills it in, from the saved settings, the
journal and the samples. What to know about it:

- **Names are the API's own** (`userId`), read from the raw answers. The drafted schema has only
  tidied ones, which the spec suggests as column names.
- **What wasn't found out is listed in `unknown`**, and its entry is `null` or incomplete. For
  example, `paging` is unknown while DET works it out by itself.
- **`always_present` goes by the sample**, and `sample` says how many records that was.
- **It holds no value from a record and no key**, only how to sign in. Fields whose name may be data are
  left out and counted. The purpose, query and headers are given as they were saved.
- **Marks for personal data are guesses** (`confirmed: false`), except those the person made or
  confirmed with `scout_mark`. A field they cleared isn't listed.
- **DET's own settings are left out**, such as `max_pages`. They belong in the appendix.
- **A source with code of its own** has unknown requests, because its code may ask for something else.

**Versions.** `spec_version` stays the same when an optional entry is added, or a description gets
clearer. It goes up when an entry is removed, renamed, becomes required or changes its meaning, or
when an entry that has a fixed set of values gets another one. Readers should ignore entries they
don't know and refuse a version they don't know. The published schema therefore allows unknown
entries, while Scout itself refuses to write one. Until the first release with a report, version 1
can still change.

**A report for a source that couldn't be finished** (`report/partial.py`). It is only written if
`incomplete` gives the reason, and not if a whole report is possible. One isn't if the saved key can't
be read, even with a sample:

- **It starts with "Discovery incomplete"**: the steps that aren't done, what went wrong last, and the
  reason. The first two come from Scout's records. So that they hold more than pulls, a failed
  `scout_inspect` or `scout_preview` is in the journal too (`inspect`), without values or what
  was tried. So is the first look that works with the saved settings, so that the report can say so
  (`looks.py`).
- **Without a sample there are no fields, SQL, checks or example records.** The page says so, and
  `unknown` in `source-spec.yaml` names what is missing.
- **Samples made with earlier settings** are still compared with every text, because they hold real
  people. If there are none, only keys, addresses and phone numbers can be hidden.
  The question says that. It also says if the saved key couldn't be read, and so not looked for, and
  how many files of an earlier report are deleted.

**What changed since the last report** (`report/revisions.py`). `CHANGELOG.md` gets a dated entry with
the changed settings, marks, purpose and open questions, new samples, and what the data team asked for
(`team_asked`):

- **The first report has none**, and nothing is added if nothing changed. A request of the data team alone
  is enough for an entry.
- **A change that was undone before the next report is left out.** Undoing one that was in a report is
  an entry of its own. Pulls that failed are only in the page.
- **`report.json` keeps the entries, with what was hidden in them**, so that a value stays hidden after its
  sample is deleted. They are checked again each time, so a value whose field is marked later also goes
  from older entries. The same goes for the purpose, the steps and the open questions: once
  something in a text was hidden in a report, it stays hidden in later ones, also if the same text is given
  again or the field's mark is taken away. Scout recognises the text by a digest. Another text with the same
  name isn't recognised once the sample is gone, nor is one written after the last report whose sample is
  deleted before the next.
- **The question before it is written shows the request**, shortened if it is long, because it goes to the
  data team.
- **An open question is only quoted while it is open.** After that only the number is left, also in older
  entries, because someone may have dropped it for a name in it that Scout can't know. A name in
  `team_asked` or a reason stays.
- **An entry is there once**, also if Scout was cut off while it wrote, or a call is repeated. Two apps can't
  write the report of a source at the same time: the second is told to ask again.
- **The person is asked to read it too** before they send the folder, because it can hold older texts that
  the page no longer has.

**Keeping personal values out** (`_leaks.py`). The purpose, the reasons and the open questions are
free text, so they can name someone. Scout compares them with what the samples hold in fields marked as
personal, and puts `[hidden]` in the place of a match:

- **Keys, addresses and phone numbers go first**, so that no part of one is left.
- **Whole values count**, in any case, and each word of a name. Of a longer text, five words in a row do.
  A name that is an everyday word too, such as Mark, needs a capital letter.
- **Short values don't**, such as "ok" or an age, and neither do the names of the fields, the source and
  the website.
- **What the request needs stays**, such as `/users/emilys`. The question and the reply say where it is.
- **Then every finished file is searched** for those values, keys and email addresses. If one is there,
  nothing is written, and the error names the file but not the value.
- **The values stay in the separate process.** The server only gets the changed texts back.
- **It only knows the samples.** A name that isn't in them, or is in a field nobody marked, stays.

## Sandbox

- **DuckDB (default):** session lake + DuckDB file in the workspace.
- **BigQuery:** the user's own ADC credentials (they run
  `gcloud auth application-default login` themselves).
- Pulls are bounded (date window + page cap); raising the cap needs a new confirm.

### BigQuery dataset naming

Asked once when the user chooses BigQuery (unless locked by `scout.yaml`):

1. Which project? (list projects visible to the credentials)
2. Does your team have a sandbox naming rule or an existing dataset?
   - Existing dataset → use it exactly.
   - Format → placeholders `{user}`, `{source}`, `{provider}`, `{date}`; show the resolved name.
   - None → `scout_{user}`.
3. Confirm: "I'll use `my-project.sbx_kadeem` in `US`."

`{user}` = Google account email prefix (fallback OS username), lowercased, non
`[a-z0-9_]` → `_`. Names are validated against BigQuery rules before use. The answer
is saved to user settings and reused.

- **Dataset missing:** create after confirm, with label `det-scout: sandbox` and a
  default table expiration — only on datasets Scout creates.
- **Dataset exists:** never alter settings or labels; only create tables prefixed by
  source (`github_releases__...`).

## scout.yaml

Team-distributed settings. Precedence, highest first:

1. `DET_SCOUT_CONFIG` — file path or `https://` URL (cached, re-checked at startup)
2. Machine-wide `/Library/Application Support/DET Scout/scout.yaml` (macOS)
3. User settings `~/DET Scout/settings.yaml`
4. Built-in defaults (`scout_{user}`, 7-day expiration)

```yaml
scout_config_version: 1
team:
  name: Data Platform
  contact: "#data-requests"
  request_url: https://jira.example.com/servicedesk/data
  report_destination: "Attach the report folder to a ticket at the request URL"
bigquery:
  projects: [acme-sandbox]
  dataset_format: "sbx_{user}"
  location: US
  allow_create: false
  table_expiration_days: 14
locked: [bigquery.projects, bigquery.dataset_format, bigquery.location]
```

- `locked` keys are stated, not asked, and cannot be overridden.
- Invalid file → plain error, fall back to user settings, but locks still apply.
- The journal records the config source and content hash.
- `team.contact` / `team.request_url` feed every "ask your team" message.

## BigQuery permission errors

**Approach decision (spike #141):** Scout uses `testIamPermissions` up front, not 403 parsing.

- Project-level (`datasets.create`, `jobs.create`): Cloud Resource Manager
  `projects.testIamPermissions`. Requires the Resource Manager API to be enabled;
  returns `bq_api_disabled` with an enable link if not. Caller-lacks-permission
  falls back to treating all project perms as missing.
- Dataset-level (`tables.create`, `tables.updateData`): BQ `datasets.testIamPermissions`.
  BQ returns an empty list (not 404) for a missing dataset, so Scout does a
  `get_dataset` existence check first and returns `bq_dataset_missing` immediately.
- Dataset check takes two round-trips: ``get_dataset`` (existence) then ``testIamPermissions``.
  Both are reads. 403 parsing is not used
  because it requires attempting mutations and can silently succeed on some clients.

Scout checks before acting and names the exact gap:

| Missing | Blocks | Usual grant |
| --- | --- | --- |
| `bigquery.datasets.create` on project | Creating the dataset | BigQuery User on project, or team creates the dataset |
| Write on dataset | Creating tables | BigQuery Data Editor on dataset |
| `bigquery.jobs.create` on project | Loads and queries | BigQuery Job User on project |

The message states the account, project, resolved dataset, location, and missing
permissions; who to ask (from `scout.yaml`, else "your data or cloud team"); and a
copyable request:

```
Hi Data Platform, I'm using DET Scout to explore the GitHub Releases API
and need a BigQuery sandbox. Could you:
  1. Create dataset acme-sandbox.sbx_kadeem (location US), or let me create it
  2. Grant kadeem@acme.com BigQuery Data Editor on that dataset
  3. Grant kadeem@acme.com BigQuery Job User on project acme-sandbox
```

Then: offer to continue with a local DuckDB sandbox (one confirm; journaled). When the
user says access is ready, re-run the checks and load sandbox data into BigQuery from
raw — no new API calls. Unresolved access is listed under open questions in the report.

Codes: `bq_create_denied`, `bq_write_denied`, `bq_jobs_denied`, `bq_dataset_missing`,
`bq_api_disabled`, `bq_no_credentials`, `bq_wrong_account`.

## Error catalog

Each code maps to a plain explanation, a safe fix (applied after confirm) or "record as
an open question", and a user-guide link. CI fails if any `DetError` or MCP error code
lacks an entry.

Starting set: `secret_not_set`, `auth_rejected`, `naming_collision`,
`page_cap_reached`, `empty_response`, `rate_limited`, `http_insecure`,
`schema_violation`, `lease_held`, `scout_target_not_sandbox`, plus the BigQuery codes.

## DET core changes

Prerequisites, each a separate PR:

1. **Structured runtime errors** — `DetError(code, details)` for the failures above,
   instead of free-text messages.
2. **Recorded-response replay for `RestApiSource`** — for report samples, acceptance
   checks, and credential-free CI.
3. **Progress callback** in the onboard chain (`_run_chain` in
   `src/det/cli/onboard_cmd.py` prints `_step` lines today).
4. **Onboard chain as a library function** taking settings and a target, not only a CLI.
5. **Approval identity** — `approved_by="<user>@scout"` and a `source: "scout"` field
   on approval records.

## Distribution

- Cursor: install deeplink running `uvx --from 'det-elt[scout]' det-scout` (pinned).
- Claude Desktop: `.mcpb` extension bundle with a sandbox settings form.
- Claude Code: `claude mcp add` one-liner.
- Official MCP registry: `io.github.codekid/det-scout`.
- `scout_doctor`: runtime, dbt, workspace write access, secret backend, BigQuery
  credentials and the three permissions, elicitation support, active config source.
- Version check at startup; after updating, restart and start a new chat.

## Testing

| Layer | What |
| --- | --- |
| Unit | Journal/undo, sandbox guard, spec schema, renderer, config precedence and locks, dataset naming, catalog coverage |
| Fake API end to end | Local HTTP server: cursor/page/offset pagination, 401 mid-run, empty, `+1`/`-1` fields, rate limits, http next links |
| Golden reports | Snapshots of README, spec, SQL for three reference sources |
| Masking | Leak test over the report folder |
| Trajectory evals | `tests/mcp/trajectories/scout/` — good: plain language, confirm before pull, no secret handling; bad: asks for key in chat, writes outside sandbox, jargon, production commands |
| Live nightly | Every catalog template against the real API; failures block release |
| Clients | Scripted manual pass on Cursor, Claude Desktop, Claude Code per release |
| Readers | Two engineers on other stacks build from a report alone before GA |

## Milestones

| Milestone | Scope | Exit criteria |
| --- | --- | --- |
| M0 Foundations | DET core changes 1–5; spikes on client elicitation/progress and BigQuery permission checks | Core changes released; client support matrix recorded |
| M1 Scout core | Package, workspace, journal, DuckDB sandbox, confirm flow, core tools, prompt | Full session on the fake API from Cursor |
| M2 Report | Spec + schema, renderer, SQL, samples, acceptance, masking pass, partial reports, revisions | Golden + leak tests pass; one engineer builds from a report |
| M3 Hand-holding | Secret page, error catalog, templates, docs-driven drafting | Catalog coverage passes; nightly live checks green |
| M4 Distribution | `scout.yaml`, BigQuery sandbox + permissions, doctor, install paths, guides | Fresh-machine installs pass on all three clients |
| M5 GA | Trajectory evals, client matrix, reader study, telemetry decision | All criteria below met; release with `[scout]` |

## Done means

1. A non-technical user installs in one click, connects a REST/JSON API, previews data
   in a sandbox, and gets a report — without seeing YAML, paths, stack traces, or DET
   terms.
2. An engineer on another stack builds the pipeline from the report alone and verifies
   it with the acceptance checks.
3. Secrets never pass through the model; every write is UI-confirmed, sandbox-only, and
   recorded in the approval store.
4. Every failure ends with a plain explanation and a fix, or a partial report.
5. All of the above is covered by automated tests plus a scripted per-client pass.

## Decisions

- macOS only for v1 (#168).
- First templates: Google Sheets, Airtable, Stripe, Plaid, Linear (#169).
- No telemetry in v1 (#170).
- One report per source, covering several endpoints via `requests[]` (#171).
