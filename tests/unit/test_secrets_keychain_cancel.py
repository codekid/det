"""What a cancelled Keychain pop-up says."""

from __future__ import annotations

import subprocess

import pytest

from det.runtime import secrets


def test_a_cancelled_popup_says_the_key_is_still_saved(monkeypatch: pytest.MonkeyPatch) -> None:
    def cancelled(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess:
        return subprocess.CompletedProcess(args, 128, "", "")

    monkeypatch.setattr(secrets, "_security", cancelled)
    with pytest.raises(secrets.SecretError) as err:
        secrets.read_keychain("ACME_KEY")
    assert "still saved" in str(err.value) and "choose Allow" in str(err.value)
