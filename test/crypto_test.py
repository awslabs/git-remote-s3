import os
import stat
import subprocess
import sys

import pytest
from mock import patch

from git_remote_s3 import S3Remote, UriScheme
from git_remote_s3 import crypto
from git_remote_s3.crypto import Crypter, CryptoError, HEADER, write_new_key_file

ENV_VARS = (
    crypto.ENV_KEY,
    crypto.ENV_KEY_FILE,
    crypto.ENV_ALLOW_PLAINTEXT,
    crypto.ENV_REQUIRE_ENCRYPTION,
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)


@pytest.fixture()
def key_path(tmp_path):
    path = tmp_path / "key"
    write_new_key_file(str(path))
    return path


def test_no_key_means_no_encryption():
    assert Crypter.from_env() is None


def test_require_encryption_without_key_fails(monkeypatch):
    monkeypatch.setenv(crypto.ENV_REQUIRE_ENCRYPTION, "1")
    with pytest.raises(CryptoError, match="no encryption key"):
        Crypter.from_env()


def test_require_encryption_is_not_relaxed_by_allow_plaintext(monkeypatch):
    monkeypatch.setenv(crypto.ENV_REQUIRE_ENCRYPTION, "1")
    monkeypatch.setenv(crypto.ENV_ALLOW_PLAINTEXT, "1")
    with pytest.raises(CryptoError):
        Crypter.from_env()


def test_strict_mode_rejects_plaintext_object_even_if_allowed(
    monkeypatch, tmp_path, key_path
):
    """A key plus REQUIRE_ENCRYPTION must not accept plaintext, whatever
    ALLOW_PLAINTEXT says."""
    monkeypatch.setenv(crypto.ENV_KEY_FILE, str(key_path))
    monkeypatch.setenv(crypto.ENV_REQUIRE_ENCRYPTION, "1")
    monkeypatch.setenv(crypto.ENV_ALLOW_PLAINTEXT, "1")
    c = Crypter.from_env()
    enc, dec = tmp_path / "enc", tmp_path / "dec"
    enc.write_bytes(b"# v2 git bundle\nplain")
    with pytest.raises(CryptoError, match="NOT encrypted"):
        c.decrypt_file(str(enc), str(dec))
    assert not dec.exists()


@pytest.mark.parametrize("value", ["on", "enabled", "2", "y"])
def test_unrecognised_strict_value_is_an_error(monkeypatch, value):
    monkeypatch.setenv(crypto.ENV_REQUIRE_ENCRYPTION, value)
    with pytest.raises(CryptoError, match="invalid value"):
        Crypter.from_env()


@pytest.mark.parametrize("value", ["0", "false", "no", ""])
def test_strict_mode_can_be_switched_off(monkeypatch, value):
    monkeypatch.setenv(crypto.ENV_REQUIRE_ENCRYPTION, value)
    assert Crypter.from_env() is None


def test_key_file_enables_encryption(monkeypatch, key_path):
    monkeypatch.setenv(crypto.ENV_KEY_FILE, str(key_path))
    assert Crypter.from_env() is not None


def test_key_from_env_enables_encryption(monkeypatch, key_path):
    monkeypatch.setenv(crypto.ENV_KEY, key_path.read_text())
    assert Crypter.from_env() is not None


def test_both_key_sources_is_an_error(monkeypatch, key_path):
    monkeypatch.setenv(crypto.ENV_KEY, key_path.read_text())
    monkeypatch.setenv(crypto.ENV_KEY_FILE, str(key_path))
    with pytest.raises(CryptoError, match="only one"):
        Crypter.from_env()


def test_invalid_key_does_not_leak_material(monkeypatch):
    monkeypatch.setenv(crypto.ENV_KEY, "not-a-key-SECRETVALUE")
    with pytest.raises(CryptoError) as e:
        Crypter.from_env()
    assert "SECRETVALUE" not in str(e.value)


def test_empty_key_file_is_an_error(monkeypatch, tmp_path):
    path = tmp_path / "empty"
    path.write_text("\n")
    path.chmod(0o600)
    monkeypatch.setenv(crypto.ENV_KEY_FILE, str(path))
    with pytest.raises(CryptoError, match="is empty"):
        Crypter.from_env()


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions")
def test_key_file_accessible_by_others_is_refused(monkeypatch, key_path):
    key_path.chmod(0o640)
    monkeypatch.setenv(crypto.ENV_KEY_FILE, str(key_path))
    with pytest.raises(CryptoError, match="chmod 600"):
        Crypter.from_env()


@pytest.mark.skipif(os.name != "posix", reason="POSIX permissions")
def test_write_new_key_file_mode_and_no_overwrite(tmp_path):
    path = tmp_path / "sub" / "key"
    write_new_key_file(str(path))
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    content = path.read_text()
    with pytest.raises(CryptoError, match="already exists"):
        write_new_key_file(str(path))
    assert path.read_text() == content


def test_write_new_key_file_removed_on_failure(tmp_path):
    path = tmp_path / "key"
    with patch.object(crypto, "generate_identity_string", side_effect=OSError("boom")):
        with pytest.raises(CryptoError):
            write_new_key_file(str(path))
    assert not path.exists()
    with patch.object(
        crypto, "generate_identity_string", side_effect=RuntimeError("boom")
    ):
        with pytest.raises(RuntimeError):
            write_new_key_file(str(path))
    assert not path.exists()


def test_roundtrip_and_header(tmp_path, key_path):
    c = Crypter(key_path.read_text())
    src, enc, dec = (tmp_path / n for n in ("src", "enc", "dec"))
    src.write_bytes(b"# v2 git bundle\nhello")
    c.encrypt_file(str(src), str(enc))
    assert enc.read_bytes().startswith(HEADER)
    c.decrypt_file(str(enc), str(dec))
    assert dec.read_bytes() == src.read_bytes()


def test_unknown_format_version_is_refused(tmp_path, key_path):
    c = Crypter(key_path.read_text())
    enc, dec = tmp_path / "enc", tmp_path / "dec"
    enc.write_bytes(crypto.MAGIC + bytes([2]) + b"whatever")
    with pytest.raises(CryptoError, match="unsupported encrypted format version"):
        c.decrypt_file(str(enc), str(dec))
    assert not dec.exists()


def test_unknown_object_is_refused(tmp_path, key_path):
    c = Crypter(key_path.read_text())
    enc, dec = tmp_path / "enc", tmp_path / "dec"
    enc.write_bytes(b"something else entirely")
    with pytest.raises(CryptoError, match="unknown format"):
        c.decrypt_file(str(enc), str(dec))


def test_plaintext_object_refused_unless_allowed(monkeypatch, tmp_path, key_path):
    c = Crypter(key_path.read_text())
    enc, dec = tmp_path / "enc", tmp_path / "dec"
    enc.write_bytes(b"# v2 git bundle\nplain")
    with pytest.raises(CryptoError, match="NOT encrypted"):
        c.decrypt_file(str(enc), str(dec))
    assert not dec.exists()
    monkeypatch.setenv(crypto.ENV_ALLOW_PLAINTEXT, "1")
    c.decrypt_file(str(enc), str(dec))
    assert dec.read_bytes() == b"# v2 git bundle\nplain"


@patch("boto3.Session.client")
def test_remote_without_key_allows_s3_zip(session_client_mock):
    remote = S3Remote(UriScheme.S3_ZIP, None, "test_bucket", "test_prefix")
    assert remote.crypter is None


@patch("boto3.Session.client")
def test_remote_with_key_refuses_s3_zip(session_client_mock, monkeypatch, key_path):
    monkeypatch.setenv(crypto.ENV_KEY_FILE, str(key_path))
    with pytest.raises(CryptoError, match="s3\\+zip"):
        S3Remote(UriScheme.S3_ZIP, None, "test_bucket", "test_prefix")


@patch("boto3.Session.client")
def test_remote_require_encryption_without_key_fails(session_client_mock, monkeypatch):
    monkeypatch.setenv(crypto.ENV_REQUIRE_ENCRYPTION, "1")
    with pytest.raises(CryptoError):
        S3Remote(UriScheme.S3, None, "test_bucket", "test_prefix")


def _block_pyrage(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyrage", None)
    monkeypatch.setitem(sys.modules, "pyrage.x25519", None)


def test_modules_import_without_pyrage():
    code = (
        "import sys; sys.modules['pyrage'] = None; "
        "sys.modules['pyrage.x25519'] = None; "
        "import git_remote_s3, git_remote_s3.remote, git_remote_s3.manage, "
        "git_remote_s3.lfs, git_remote_s3.crypto"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


@patch("boto3.Session.client")
def test_no_key_mode_does_not_need_pyrage(session_client_mock, monkeypatch):
    _block_pyrage(monkeypatch)
    assert Crypter.from_env() is None
    remote = S3Remote(UriScheme.S3, None, "test_bucket", "test_prefix")
    assert remote.crypter is None


def test_key_without_pyrage_gives_install_hint(monkeypatch, key_path):
    key = key_path.read_text()
    _block_pyrage(monkeypatch)
    monkeypatch.setenv(crypto.ENV_KEY, key)
    with pytest.raises(CryptoError, match=r"git-remote-s3\[encryption\]"):
        Crypter.from_env()


def test_keygen_without_pyrage_gives_install_hint(monkeypatch, tmp_path):
    _block_pyrage(monkeypatch)
    path = tmp_path / "key"
    with pytest.raises(CryptoError, match=r"git-remote-s3\[encryption\]"):
        write_new_key_file(str(path))
    assert not path.exists()
