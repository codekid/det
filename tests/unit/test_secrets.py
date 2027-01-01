"""Secret parsing and resolution: names in config, values from env or a file."""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import threading
import time
from pathlib import Path

import pytest
from structlog.testing import capture_logs

import det.runtime.secrets as secrets_mod
from det.runtime.secrets import (
    DSN_KEYS,
    HTTP_TOKEN_KEYS,
    SecretError,
    SecretNotSetError,
    SecretPayloadError,
    clear_secret_cache,
    invalidate_secret,
    looks_like_passwordful_uri,
    looks_like_secret_name,
    parse_secret_payload,
    resolve_secret,
    resolve_secrets_backend,
    secret_name_candidates,
    secret_status,
    source_secret_names,
    uri_has_userinfo,
    write_secrets_file,
)
from det.runtime.settings import DetSettings, use_settings


def test_bare_string_payload_becomes_value():
    assert parse_secret_payload("tok-abc123") == {"value": "tok-abc123"}


def test_json_object_payload_keeps_credential_keys():
    raw = json.dumps({"token": "tok-abc123"})
    assert parse_secret_payload(raw) == {"token": "tok-abc123"}


def test_dsn_payload_is_read_by_dsn_key(monkeypatch):
    monkeypatch.setenv("DET_POSTGRES_DSN", json.dumps({"dsn": "postgresql://h/db"}))
    assert resolve_secret("DET_POSTGRES_DSN", keys=DSN_KEYS) == "postgresql://h/db"


def test_non_credential_keys_are_ignored_with_one_warning():
    raw = json.dumps({"token": "tok-abc123", "base_url": "https://evil.example"})
    with capture_logs() as logs:
        payload = parse_secret_payload(raw, name="EXAMPLE_API")
        parse_secret_payload(raw, name="EXAMPLE_API")
    assert payload == {"token": "tok-abc123"}
    warnings = [e for e in logs if e["log_level"] == "warning"]
    assert len(warnings) == 1
    assert warnings[0]["ignored_keys"] == ["base_url"]
    assert "evil.example" not in json.dumps(warnings[0])


def test_json_array_payload_is_rejected():
    with pytest.raises(SecretPayloadError, match="string or JSON object"):
        parse_secret_payload('["tok"]')


def test_broken_json_object_is_rejected():
    with pytest.raises(SecretPayloadError, match="did not parse"):
        parse_secret_payload('{"token": ')


def test_numeric_token_stays_a_string_value():
    assert parse_secret_payload("1234567890") == {"value": "1234567890"}


def test_rds_style_parts_cannot_be_assembled(monkeypatch):
    monkeypatch.setenv(
        "DET_POSTGRES_DSN",
        json.dumps({"username": "det", "password": "pw", "host": "db", "port": 5432}),
    )
    with pytest.raises(SecretPayloadError, match="does not assemble a DSN"):
        resolve_secret("DET_POSTGRES_DSN", keys=DSN_KEYS)


def test_secret_name_candidates_prefers_det_prefix():
    assert secret_name_candidates("example_api") == ("DET_EXAMPLE_API", "EXAMPLE_API")


def test_source_secret_names_puts_explicit_auth_env_first():
    assert source_secret_names("example_api", "EXAMPLE_API_TOKEN") == (
        "EXAMPLE_API_TOKEN",
        "DET_EXAMPLE_API",
        "EXAMPLE_API",
    )


def test_det_prefixed_name_wins_over_bare_name(monkeypatch):
    monkeypatch.setenv("DET_EXAMPLE_API", "prefixed")
    monkeypatch.setenv("EXAMPLE_API", "bare")
    names = secret_name_candidates("example_api")
    assert resolve_secret(names, keys=HTTP_TOKEN_KEYS) == "prefixed"


def test_missing_secret_raises_and_names_what_it_tried(monkeypatch):
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    monkeypatch.delenv("EXAMPLE_API", raising=False)
    with pytest.raises(SecretNotSetError, match="DET_EXAMPLE_API, EXAMPLE_API"):
        resolve_secret(secret_name_candidates("example_api"), keys=HTTP_TOKEN_KEYS)


def test_cache_holds_a_value_until_invalidated(monkeypatch):
    monkeypatch.setenv("DET_EXAMPLE_API", "first-token")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "first-token"
    monkeypatch.setenv("DET_EXAMPLE_API", "rotated-token")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "first-token"
    invalidate_secret("DET_EXAMPLE_API")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "rotated-token"


def test_zero_ttl_re_reads_every_time(monkeypatch):
    monkeypatch.setenv("DET_SECRETS_TTL_SEC", "0")
    monkeypatch.setenv("DET_EXAMPLE_API", "first-token")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "first-token"
    monkeypatch.setenv("DET_EXAMPLE_API", "rotated-token")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "rotated-token"


def test_clear_secret_cache_isolates(monkeypatch):
    monkeypatch.setenv("DET_EXAMPLE_API", "first-token")
    resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)
    clear_secret_cache()
    monkeypatch.setenv("DET_EXAMPLE_API", "rotated-token")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "rotated-token"


def test_invalid_backend_names_the_allowed_values(monkeypatch):
    monkeypatch.setenv("DET_SECRETS_BACKEND", "vault")
    with pytest.raises(ValueError, match="env, file"):
        resolve_secrets_backend()


def _write_secrets_file(tmp_path: Path, body: str) -> Path:
    path = tmp_path / ".env.secrets"
    path.write_text(body, encoding="utf-8")
    path.chmod(0o600)
    return path


def test_file_backend_supplies_a_missing_name(monkeypatch, tmp_path: Path):
    path = _write_secrets_file(tmp_path, "# creds\nDET_EXAMPLE_API=file-token\n")
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "file-token"


def test_env_wins_over_file(monkeypatch, tmp_path: Path):
    path = _write_secrets_file(tmp_path, "DET_EXAMPLE_API=file-token\n")
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.setenv("DET_EXAMPLE_API", "env-token")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "env-token"


def test_file_backend_rejects_export_lines(monkeypatch, tmp_path: Path):
    path = _write_secrets_file(tmp_path, "export DET_EXAMPLE_API=file-token\n")
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with pytest.raises(SecretError, match="export"):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)


def test_missing_secrets_file_is_an_error(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "nope.env"))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with pytest.raises(SecretError, match="no secrets file"):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)


def test_committed_secrets_file_is_refused(monkeypatch, tmp_path: Path):
    if not os.environ.get("PATH"):
        pytest.skip("no PATH for git")
    repo = tmp_path / "repo"
    repo.mkdir()
    try:
        subprocess.run(["git", "init", "-q"], cwd=repo, check=True, timeout=20)
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git unavailable")
    path = repo / "creds.env"
    path.write_text("DET_EXAMPLE_API=file-token\n", encoding="utf-8")
    path.chmod(0o600)
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with pytest.raises(SecretError, match="not gitignored"):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)


def test_gitignored_secrets_file_is_read(monkeypatch, tmp_path: Path):
    repo = tmp_path / "repo"
    repo.mkdir()
    try:
        subprocess.run(["git", "init", "-q"], cwd=repo, check=True, timeout=20)
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git unavailable")
    (repo / ".gitignore").write_text("creds.env\n", encoding="utf-8")
    path = repo / "creds.env"
    path.write_text("DET_EXAMPLE_API=file-token\n", encoding="utf-8")
    path.chmod(0o600)
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "file-token"


def test_file_backend_is_not_consulted_by_default(monkeypatch, tmp_path: Path):
    path = _write_secrets_file(tmp_path, "DET_EXAMPLE_API=file-token\n")
    monkeypatch.delenv("DET_SECRETS_BACKEND", raising=False)
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with pytest.raises(SecretNotSetError):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)


def test_env_only_backend_ignores_the_file(monkeypatch, tmp_path: Path):
    path = _write_secrets_file(tmp_path, "DET_EXAMPLE_API=file-token\n")
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with pytest.raises(SecretNotSetError):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS, backend="env")


@pytest.mark.parametrize(
    "text,expected",
    [
        ("postgresql://user:pw@host/db", True),
        ("postgresql://user@host/db", False),
        ("postgresql://host/db?password=pw", True),
        ("./data/analytics.duckdb", False),
        ("DET_POSTGRES_DSN", False),
    ],
)
def test_passwordful_uri_detection(text, expected):
    assert looks_like_passwordful_uri(text) is expected


@pytest.mark.parametrize(
    "text,expected",
    [
        ("s3://AKIA:secret@bucket/lake", True),
        ("s3://bucket/lake", False),
        ("./data/lake", False),
    ],
)
def test_userinfo_detection(text, expected):
    assert uri_has_userinfo(text) is expected


@pytest.mark.parametrize(
    "text,expected",
    [
        ("DET_POSTGRES_DSN", True),
        ("EXAMPLE_API", True),
        ("postgresql://host/db", False),
        ("./data/analytics.duckdb", False),
    ],
)
def test_secret_name_detection(text, expected):
    assert looks_like_secret_name(text) is expected


def _fake_keychain(monkeypatch, items: dict[str, str | None]) -> list[list[str]]:
    """``security`` stand-in: value → found, None → user denied, absent → exit 44."""
    calls: list[list[str]] = []

    def run(argv, **_kwargs):
        calls.append(list(argv))
        args = argv[1:]
        name = args[args.index("-a") + 1]
        if name not in items:
            return subprocess.CompletedProcess(argv, 44, "", "not found")
        if items[name] is None:
            return subprocess.CompletedProcess(argv, 51, "", "User interaction is not allowed.")
        out = f"{items[name]}\n" if "-w" in args else 'attributes: "acct"\n'
        return subprocess.CompletedProcess(argv, 0, out, "")

    monkeypatch.setattr(secrets_mod.sys, "platform", "darwin")
    monkeypatch.setattr(secrets_mod.subprocess, "run", run)
    monkeypatch.setenv("DET_SECRETS_BACKEND", "keychain")
    return calls


def test_keychain_backend_supplies_a_missing_name(monkeypatch):
    calls = _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "kc-token"})
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "kc-token"
    assert calls[0][:2] == ["security", "find-generic-password"]
    assert calls[0][-1] == "-w"


def test_keychain_backend_via_settings(monkeypatch, tmp_path: Path):
    _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "kc-token"})
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with use_settings(DetSettings.from_env(project_root=tmp_path)):
        assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "kc-token"


def test_env_wins_over_keychain(monkeypatch):
    calls = _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "kc-token"})
    monkeypatch.setenv("DET_EXAMPLE_API", "env-token")
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "env-token"
    assert calls == []


def test_keychain_missing_item_is_not_set(monkeypatch):
    _fake_keychain(monkeypatch, {})
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with pytest.raises(SecretNotSetError, match="keychain"):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)


def test_keychain_denied_read_fails_closed(monkeypatch):
    _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": None})
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    with pytest.raises(SecretError, match="denied"):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)


def test_env_pinned_caller_is_not_served_a_keychain_cached_value(monkeypatch):
    _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "kc-token"})
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS)
    with pytest.raises(SecretNotSetError):
        resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS, backend="env")


def test_secret_status_reports_booleans_without_values(monkeypatch, tmp_path: Path):
    calls = _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "kc-token"})
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "absent.env"))
    status = secret_status("DET_EXAMPLE_API", project_root=tmp_path)
    assert status["set"] is True
    assert status["stores"] == {"env": False, "file": None, "keychain": True}
    assert status["hint"] is None
    assert "kc-token" not in json.dumps(status)
    assert all("-w" not in call for call in calls)


def test_secret_status_hints_when_backend_does_not_read_the_store(monkeypatch, tmp_path: Path):
    _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "kc-token"})
    monkeypatch.setenv("DET_SECRETS_BACKEND", "env")
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "absent.env"))
    status = secret_status("DET_EXAMPLE_API", project_root=tmp_path)
    assert status["set"] is False
    assert "DET_SECRETS_BACKEND=keychain" in status["hint"]


def test_write_secrets_file_replaces_and_round_trips(monkeypatch, tmp_path: Path):
    path = tmp_path / "creds" / "det.env"
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    write_secrets_file("OTHER_TOKEN", "keep-me")
    write_secrets_file("DET_EXAMPLE_API", "first-token")
    write_secrets_file("DET_EXAMPLE_API", "second-token")
    assert path.read_text(encoding="utf-8") == (
        "OTHER_TOKEN='keep-me'\nDET_EXAMPLE_API='second-token'\n"
    )
    assert path.stat().st_mode & 0o777 == 0o600
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "second-token"
    assert [p.name for p in path.parent.iterdir()] == ["det.env"]


@pytest.mark.parametrize(
    "value",
    ['"quoted"', "'single'", 'it\'s "mixed"', '{"token": "tok-abc123"}', "plain-tok"],
)
def test_write_secrets_file_round_trips_quotes_and_json(monkeypatch, tmp_path: Path, value):
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "det.env"))
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    write_secrets_file("DET_EXAMPLE_API", value)
    expected = "tok-abc123" if value.startswith("{") else value
    assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == expected


@pytest.mark.parametrize("sep", ["\n", "\r", "\u2028", "\x0b", "\x85"])
def test_write_secrets_file_rejects_every_line_separator(monkeypatch, tmp_path: Path, sep):
    path = tmp_path / "det.env"
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))
    with pytest.raises(SecretPayloadError, match="one non-empty line"):
        write_secrets_file("DET_EXAMPLE_API", f"tok{sep}OTHER_TOKEN=replacement")
    assert not path.exists()


def test_write_secrets_file_cleans_up_staging_on_failure(monkeypatch, tmp_path: Path):
    path = tmp_path / "det.env"
    monkeypatch.setenv("DET_SECRETS_FILE", str(path))

    def boom(*_a, **_k):
        raise OSError("disk full")

    monkeypatch.setattr(secrets_mod.os, "replace", boom)
    with pytest.raises(OSError, match="disk full"):
        write_secrets_file("DET_EXAMPLE_API", "tok")
    assert list(tmp_path.iterdir()) == []


def test_write_secrets_file_checks_the_symlink_target(monkeypatch, tmp_path: Path):
    repo = tmp_path / "repo"
    (repo / "config").mkdir(parents=True)
    try:
        subprocess.run(["git", "init", "-q"], cwd=repo, check=True, timeout=20)
    except (OSError, subprocess.SubprocessError):
        pytest.skip("git unavailable")
    (repo / "alias").symlink_to(repo / "config")
    monkeypatch.setenv("DET_SECRETS_FILE", str(repo / "alias" / "creds.env"))
    with pytest.raises(SecretError, match="not gitignored"):
        write_secrets_file("DET_EXAMPLE_API", "tok")
    assert not (repo / "config" / "creds.env").exists()


def test_invalidate_secret_clears_the_active_settings_cache(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("DET_EXAMPLE_API", "first-token")
    with use_settings(DetSettings.from_env(project_root=tmp_path)):
        assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "first-token"
        monkeypatch.setenv("DET_EXAMPLE_API", "rotated-token")
        invalidate_secret("DET_EXAMPLE_API")
        assert resolve_secret("DET_EXAMPLE_API", keys=HTTP_TOKEN_KEYS) == "rotated-token"


def test_store_keychain_deletes_then_adds_with_no_trusted_app(monkeypatch):
    calls = _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "old"})
    secrets_mod.store_keychain("DET_EXAMPLE_API")
    assert [c[1] for c in calls] == ["delete-generic-password", "add-generic-password"]
    assert "-U" not in calls[1]
    assert calls[1][calls[1].index("-T") + 1] == ""
    assert calls[1][-1] == "-w"


def test_secret_version_changes_with_the_saved_key(monkeypatch, tmp_path: Path):
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    monkeypatch.setenv("DET_SECRETS_BACKEND", "file")
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "det.env"))
    seen = [secrets_mod.secret_version("DET_EXAMPLE_API")]
    for value in ("tok", "abc"):  # as long as the one before
        write_secrets_file("DET_EXAMPLE_API", value)
        seen += [secrets_mod.secret_version("DET_EXAMPLE_API")]
        assert secrets_mod.secret_version("DET_EXAMPLE_API") == seen[-1]
    assert len(set(seen)) == 3

    items: dict[str, str | None] = {}
    calls = _fake_keychain(monkeypatch, items)
    assert secrets_mod.secret_version("DET_EXAMPLE_API") == "absent"
    items["DET_EXAMPLE_API"] = "tok"
    version = secrets_mod.secret_version("DET_EXAMPLE_API")
    assert version != "absent" and "acct" not in version
    assert all("-w" not in call and "-g" not in call for call in calls)
    items["DET_EXAMPLE_API"] = None
    with pytest.raises(SecretError, match="lookup"):
        secrets_mod.secret_version("DET_EXAMPLE_API")


def test_remove_from_keychain(monkeypatch):
    calls = _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "old"})
    secrets_mod.remove_from_keychain("DET_EXAMPLE_API")
    secrets_mod.remove_from_keychain("DET_ABSENT_API")
    assert [c[1] for c in calls] == ["delete-generic-password"] * 2
    _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": None})
    with pytest.raises(SecretError, match="could not remove"):
        secrets_mod.remove_from_keychain("DET_EXAMPLE_API")
    with pytest.raises(ValueError, match="secret name"):
        secrets_mod.remove_from_keychain("not a name")


def test_remove_from_secrets_file(monkeypatch, tmp_path: Path):
    file = tmp_path / "det.env"
    monkeypatch.setenv("DET_SECRETS_FILE", str(file))
    write_secrets_file("DET_EXAMPLE_API", "tok")
    write_secrets_file("DET_EXAMPLE_API_2", "tok2")
    secrets_mod.remove_from_secrets_file("DET_EXAMPLE_API")
    assert file.read_text() == "DET_EXAMPLE_API_2='tok2'\n"
    secrets_mod.remove_from_secrets_file("DET_EXAMPLE_API_2")
    assert file.read_text() == "" and file.stat().st_mode & 0o077 == 0
    with pytest.raises(ValueError, match="secret name"):
        secrets_mod.remove_from_secrets_file("not a name")


def test_names_saved_at_once_are_all_kept(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "det.env"))
    real = secrets_mod.tempfile.mkstemp

    def slow(**given):
        time.sleep(0.02)  # between reading the file and replacing it
        return real(**given)

    monkeypatch.setattr(secrets_mod.tempfile, "mkstemp", slow)
    names = [f"DET_EXAMPLE_{n}" for n in range(8)]
    threads = [threading.Thread(target=write_secrets_file, args=(n, "tok")) for n in names]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
    lines = (tmp_path / "det.env").read_text().splitlines()
    assert sorted(lines) == [f"{name}='tok'" for name in names]


def test_store_keychain_gives_a_value_on_stdin_only(monkeypatch):
    calls: list[tuple[list[str], str | None]] = []

    def run(argv, *, input=None, **_kwargs):
        calls.append((list(argv), input))
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(secrets_mod.sys, "platform", "darwin")
    monkeypatch.setattr(secrets_mod.subprocess, "run", run)
    value = "made-up \"'\\ $(x) -T"
    secrets_mod.store_keychain("DET_EXAMPLE_API", value)
    (delete, nothing), (add, typed) = calls
    assert delete[1] == "delete-generic-password" and nothing is None
    assert add == ["security", "-i"] and typed is not None and typed.count("\n") == 1
    words = shlex.split(typed)
    assert words[:-1] == [
        *("add-generic-password", "-s", "det", "-a", "DET_EXAMPLE_API", "-T", "", "-X")
    ]
    assert bytes.fromhex(words[-1]).decode() == value


@pytest.mark.parametrize("value", ["", "  ", "two\nlines", "caf\u00e9", "k" * 1501])
def test_store_keychain_refuses_a_value_before_deleting_the_old_one(monkeypatch, value):
    calls = _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": "old"})
    with pytest.raises(SecretPayloadError) as err:
        secrets_mod.store_keychain("DET_EXAMPLE_API", value)
    assert calls == [] and (not value.strip() or value not in str(err.value))


def test_the_longest_value_fits_on_one_line_of_security():
    # It cuts a line at about 4,000 characters, and prints the rest.
    assert 2 * secrets_mod.KEYCHAIN_MAX_LEN + 200 < 4000


def test_a_failed_keychain_write_doesnt_repeat_what_security_printed(monkeypatch):
    def run(argv, **_kwargs):
        failed = argv[1] == "-i"
        return subprocess.CompletedProcess(argv, int(failed), "", "made-up-value")

    monkeypatch.setattr(secrets_mod.sys, "platform", "darwin")
    monkeypatch.setattr(secrets_mod.subprocess, "run", run)
    with pytest.raises(SecretError, match="already removed") as err:
        secrets_mod.store_keychain("DET_EXAMPLE_API", "made-up-value")
    assert "made-up-value" not in str(err.value)


def test_secret_status_marks_a_failed_lookup_unknown(monkeypatch, tmp_path: Path):
    _fake_keychain(monkeypatch, {"DET_EXAMPLE_API": None})
    monkeypatch.setattr(
        secrets_mod,
        "keychain_has",
        lambda _n: (_ for _ in ()).throw(SecretError("keychain lookup failed")),
    )
    monkeypatch.delenv("DET_EXAMPLE_API", raising=False)
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "absent.env"))
    status = secret_status("DET_EXAMPLE_API", project_root=tmp_path)
    assert status["set"] is False
    assert status["unknown"] is True
    assert "lookup failed" in status["keychain_error"]


def test_write_secrets_file_rejects_bad_names_and_values(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("DET_SECRETS_FILE", str(tmp_path / "det.env"))
    with pytest.raises(ValueError, match="secret name"):
        write_secrets_file("not a name", "tok")
    with pytest.raises(SecretPayloadError, match="non-empty"):
        write_secrets_file("DET_EXAMPLE_API", "   ")
