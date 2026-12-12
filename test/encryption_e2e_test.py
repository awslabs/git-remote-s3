"""End to end tests of client-side encryption against a local moto server.

They drive the real `git` with the real `git-remote-s3` helper. They need
`moto[server]` and are skipped when it is not installed.
"""

import os
import socket
import subprocess
import sys
import uuid

import boto3
import pytest

from git_remote_s3.crypto import HEADER

ThreadedMotoServer = pytest.importorskip("moto.server").ThreadedMotoServer

SECRET = "TOP-SECRET-MARKER-9f3a1c7e-do-not-leak"


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def moto_endpoint():
    port = _free_port()
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=port, verbose=False)
    server.start()
    yield f"http://127.0.0.1:{port}"
    server.stop()


@pytest.fixture()
def env(tmp_path, moto_endpoint, monkeypatch):
    cfg = tmp_path / "aws_config"
    cfg.write_text("[default]\ns3 =\n    addressing_style = path\n")
    home = tmp_path / "home"
    home.mkdir()
    for k in ("NO_PROXY", "no_proxy"):
        monkeypatch.setenv(k, "127.0.0.1,localhost")
    e = dict(os.environ)
    for k in (
        "GIT_REMOTE_S3_KEY",
        "GIT_REMOTE_S3_KEY_FILE",
        "GIT_REMOTE_S3_ALLOW_PLAINTEXT",
        "GIT_REMOTE_S3_REQUIRE_ENCRYPTION",
    ):
        e.pop(k, None)
    e.update(
        HOME=str(home),
        PATH=os.path.dirname(sys.executable) + os.pathsep + e["PATH"],
        AWS_ENDPOINT_URL=moto_endpoint,
        AWS_ACCESS_KEY_ID="testing",
        AWS_SECRET_ACCESS_KEY="testing",
        AWS_DEFAULT_REGION="us-east-1",
        AWS_CONFIG_FILE=str(cfg),
        AWS_REQUEST_CHECKSUM_CALCULATION="when_required",
        AWS_RESPONSE_CHECKSUM_VALIDATION="when_required",
        GIT_AUTHOR_NAME="t",
        GIT_AUTHOR_EMAIL="t@e.x",
        GIT_COMMITTER_NAME="t",
        GIT_COMMITTER_EMAIL="t@e.x",
    )
    return e


@pytest.fixture()
def s3(env, moto_endpoint):
    return boto3.client(
        "s3",
        endpoint_url=moto_endpoint,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        region_name="us-east-1",
    )


@pytest.fixture()
def bucket(s3):
    name = "b" + uuid.uuid4().hex[:12]
    s3.create_bucket(Bucket=name)
    return name


@pytest.fixture()
def keyfile(tmp_path, env):
    path = tmp_path / "key"
    r = subprocess.run(
        ["git-s3", "keygen", "-o", str(path)], env=env, capture_output=True, text=True
    )
    assert r.returncode == 0, r.stderr
    return path


def run(args, cwd, env, check=True):
    r = subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True)
    if check:
        assert r.returncode == 0, f"{args}\nSTDOUT:{r.stdout}\nSTDERR:{r.stderr}"
    return r


def make_repo(path, env):
    path.mkdir()
    run(["git", "init", "-q", "-b", "main"], path, env)
    (path / "secret.txt").write_text(f"{SECRET}\n" + "line\n" * 2000)
    run(["git", "add", "."], path, env)
    run(["git", "commit", "-q", "-m", "init"], path, env)
    return path


def keyenv(env, keyfile):
    e = dict(env)
    e["GIT_REMOTE_S3_KEY_FILE"] = str(keyfile)
    return e


def all_objects(s3, bucket):
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", [])]
    return keys


def bundle_keys(s3, bucket):
    return [k for k in all_objects(s3, bucket) if k.endswith(".bundle")]


def body(s3, bucket, key):
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def test_keygen_perms_and_no_stdout(tmp_path, env):
    path = tmp_path / "k"
    r = run(["git-s3", "keygen", "-o", str(path)], tmp_path, env)
    assert r.stdout == ""
    key = path.read_text().strip()
    assert key.startswith("AGE-SECRET-KEY-")
    assert key not in r.stderr
    assert (path.stat().st_mode & 0o777) == 0o600
    again = run(["git-s3", "keygen", "-o", str(path)], tmp_path, env, check=False)
    assert again.returncode != 0 and path.read_text().strip() == key


def test_roundtrip_multi_branch_and_repush(tmp_path, env, s3, bucket, keyfile):
    e = keyenv(env, keyfile)
    repo = make_repo(tmp_path / "orig", e)
    run(["git", "checkout", "-q", "-b", "feature/x"], repo, e)
    (repo / "f.txt").write_text("feature\n")
    run(["git", "add", "."], repo, e)
    run(["git", "commit", "-q", "-m", "feat"], repo, e)
    run(["git", "checkout", "-q", "main"], repo, e)
    url = f"s3://{bucket}/team/repo"
    run(["git", "remote", "add", "s3", url], repo, e)
    run(["git", "push", "s3", "main", "feature/x"], repo, e)

    # second version of main replaces the old bundle
    (repo / "secret.txt").write_text(f"{SECRET}-v2\n")
    run(["git", "commit", "-q", "-am", "v2"], repo, e)
    run(["git", "push", "s3", "main"], repo, e)
    keys = bundle_keys(s3, bucket)
    assert len([k for k in keys if "/refs/heads/main/" in k]) == 1
    assert len([k for k in keys if "/refs/heads/feature/x/" in k]) == 1
    assert not [k for k in all_objects(s3, bucket) if k.endswith(".lock")]

    # only ciphertext in the bucket
    for k in keys:
        raw = body(s3, bucket, k)
        assert raw.startswith(HEADER)
        assert not raw.startswith(b"# v2 git bundle")
        assert not raw.startswith(b"# v3 git bundle")
        assert SECRET.encode() not in raw
        assert b"secret.txt" not in raw

    dst = tmp_path / "clone"
    run(["git", "clone", "-q", url, str(dst)], tmp_path, e)
    assert (dst / "secret.txt").read_text() == (repo / "secret.txt").read_text()
    run(["git", "checkout", "-q", "feature/x"], dst, e)
    assert (dst / "f.txt").read_text() == "feature\n"
    r = run(["git", "ls-remote", url], tmp_path, e)
    assert "refs/heads/main" in r.stdout and "refs/heads/feature/x" in r.stdout

    # doctor still works
    run(["git", "remote", "add", "s3d", url], dst, e)
    r = run(["git-s3", "doctor", "s3d", "main"], dst, e)
    assert "Ok" in r.stdout


def test_wrong_key_fails(tmp_path, env, s3, bucket, keyfile):
    e = keyenv(env, keyfile)
    repo = make_repo(tmp_path / "orig", e)
    url = f"s3://{bucket}/r"
    run(["git", "remote", "add", "s3", url], repo, e)
    run(["git", "push", "s3", "main"], repo, e)
    other = tmp_path / "other"
    run(["git-s3", "keygen", "-o", str(other)], tmp_path, env)
    r = run(
        ["git", "clone", url, str(tmp_path / "c")],
        tmp_path,
        keyenv(env, other),
        check=False,
    )
    assert r.returncode != 0
    assert "decryption failed" in r.stderr
    assert not (tmp_path / "c" / "secret.txt").exists()


@pytest.mark.parametrize("mode", ["flip", "truncate", "append"])
def test_tampered_object_detected(tmp_path, env, s3, bucket, keyfile, mode):
    e = keyenv(env, keyfile)
    repo = make_repo(tmp_path / "orig", e)
    url = f"s3://{bucket}/r"
    run(["git", "remote", "add", "s3", url], repo, e)
    run(["git", "push", "s3", "main"], repo, e)
    (key,) = bundle_keys(s3, bucket)
    raw = bytearray(body(s3, bucket, key))
    if mode == "flip":
        raw[len(raw) // 2] ^= 0x01
    elif mode == "truncate":
        raw = raw[:-100]
    else:
        raw += b"junk"
    s3.put_object(Bucket=bucket, Key=key, Body=bytes(raw))
    r = run(["git", "clone", url, str(tmp_path / "c")], tmp_path, e, check=False)
    assert r.returncode != 0
    assert "decryption failed" in r.stderr


def test_swapped_object_between_refs_detected(tmp_path, env, s3, bucket, keyfile):
    e = keyenv(env, keyfile)
    repo = make_repo(tmp_path / "orig", e)
    run(["git", "checkout", "-q", "-b", "other"], repo, e)
    (repo / "o.txt").write_text("o\n")
    run(["git", "add", "."], repo, e)
    run(["git", "commit", "-q", "-m", "o"], repo, e)
    url = f"s3://{bucket}/r"
    run(["git", "remote", "add", "s3", url], repo, e)
    run(["git", "push", "s3", "main", "other"], repo, e)
    km = [k for k in bundle_keys(s3, bucket) if "/main/" in k][0]
    ko = [k for k in bundle_keys(s3, bucket) if "/other/" in k][0]
    s3.put_object(
        Bucket=bucket, Key=km, Body=body(s3, bucket, ko)
    )  # valid ciphertext, wrong place
    r = run(["git", "clone", url, str(tmp_path / "c")], tmp_path, e, check=False)
    assert r.returncode != 0
    assert "rejected" in r.stderr


def test_no_key_behaves_like_upstream(tmp_path, env, s3, bucket):
    """Without a key and without strict mode nothing changes: plain bundles."""
    repo = make_repo(tmp_path / "orig", env)
    url = f"s3://{bucket}/r"
    run(["git", "remote", "add", "s3", url], repo, env)
    run(["git", "push", "s3", "main"], repo, env)
    (key,) = bundle_keys(s3, bucket)
    raw = body(s3, bucket, key)
    assert raw.startswith(b"# v2 git bundle") or raw.startswith(b"# v3 git bundle")
    assert not raw.startswith(HEADER)
    run(["git", "clone", "-q", url, str(tmp_path / "c")], tmp_path, env)
    assert (tmp_path / "c" / "secret.txt").read_text().startswith(SECRET)


def test_require_encryption_refuses_push_and_clone(tmp_path, env, s3, bucket, keyfile):
    strict = dict(env, GIT_REMOTE_S3_REQUIRE_ENCRYPTION="1")
    repo = make_repo(tmp_path / "orig", env)
    url = f"s3://{bucket}/r"
    run(["git", "remote", "add", "s3", url], repo, env)
    r = run(["git", "push", "s3", "main"], repo, strict, check=False)
    assert r.returncode != 0
    assert "no encryption key is configured" in r.stderr
    assert bundle_keys(s3, bucket) == []
    # clone also refuses
    run(["git", "push", "s3", "main"], repo, keyenv(env, keyfile))
    r = run(["git", "clone", url, str(tmp_path / "c")], tmp_path, strict, check=False)
    assert r.returncode != 0
    assert "no encryption key is configured" in r.stderr
    assert not (tmp_path / "c").exists()
    # with a key, strict mode works
    run(
        ["git", "clone", "-q", url, str(tmp_path / "c2")],
        tmp_path,
        dict(keyenv(env, keyfile), GIT_REMOTE_S3_REQUIRE_ENCRYPTION="1"),
    )
    assert (tmp_path / "c2" / "secret.txt").exists()


def test_empty_key_file_does_not_fall_back_to_plaintext(
    tmp_path, env, s3, bucket, keyfile
):
    repo = make_repo(tmp_path / "orig", env)
    run(["git", "remote", "add", "s3", f"s3://{bucket}/r"], repo, env)
    empty = tmp_path / "empty"
    empty.write_text("")
    empty.chmod(0o600)
    r = run(["git", "push", "s3", "main"], repo, keyenv(env, empty), check=False)
    assert r.returncode != 0 and "is empty" in r.stderr
    assert bundle_keys(s3, bucket) == []


def test_missing_or_open_key_file_refused(tmp_path, env, bucket, keyfile):
    repo = make_repo(tmp_path / "orig", env)
    run(["git", "remote", "add", "s3", f"s3://{bucket}/r"], repo, env)
    e = dict(env, GIT_REMOTE_S3_KEY_FILE=str(tmp_path / "nope"))
    r = run(["git", "push", "s3", "main"], repo, e, check=False)
    assert r.returncode != 0 and "cannot read key file" in r.stderr
    keyfile.chmod(0o644)
    r = run(["git", "push", "s3", "main"], repo, keyenv(env, keyfile), check=False)
    assert r.returncode != 0 and "chmod 600" in r.stderr


def test_key_from_env_var(tmp_path, env, s3, bucket, keyfile):
    e = dict(
        env,
        GIT_REMOTE_S3_KEY=keyfile.read_text().strip(),
        GIT_REMOTE_S3_REQUIRE_ENCRYPTION="1",
    )
    repo = make_repo(tmp_path / "orig", e)
    url = f"s3://{bucket}/r"
    run(["git", "remote", "add", "s3", url], repo, e)
    run(["git", "push", "s3", "main"], repo, e)
    run(["git", "clone", "-q", url, str(tmp_path / "c")], tmp_path, e)
    assert (tmp_path / "c" / "secret.txt").exists()


def test_plaintext_object_needs_explicit_permission(tmp_path, env, s3, bucket, keyfile):
    # pushed before encryption was enabled (no key)
    repo = make_repo(tmp_path / "orig", env)
    url = f"s3://{bucket}/r"
    run(["git", "remote", "add", "s3", url], repo, env)
    run(["git", "push", "s3", "main"], repo, env)
    (key,) = bundle_keys(s3, bucket)
    raw = body(s3, bucket, key)
    assert raw.startswith(b"# v2 git bundle") or raw.startswith(b"# v3 git bundle")
    # key present, legacy object: refused by default
    e = keyenv(env, keyfile)
    r = run(["git", "clone", url, str(tmp_path / "c")], tmp_path, e, check=False)
    assert r.returncode != 0 and "NOT encrypted" in r.stderr
    # explicitly allowed
    e2 = dict(e, GIT_REMOTE_S3_ALLOW_PLAINTEXT="1")
    run(["git", "clone", "-q", url, str(tmp_path / "c2")], tmp_path, e2)
    assert (tmp_path / "c2" / "secret.txt").exists()
    # next push with key re-encrypts
    (repo / "x").write_text("x")
    run(["git", "add", "."], repo, e)
    run(["git", "commit", "-q", "-m", "x"], repo, e)
    run(["git", "push", "s3", "main"], repo, e)
    (key,) = bundle_keys(s3, bucket)
    assert body(s3, bucket, key).startswith(HEADER)


def test_s3_zip_refused_with_encryption(tmp_path, env, bucket, keyfile):
    e = keyenv(env, keyfile)
    repo = make_repo(tmp_path / "orig", e)
    run(["git", "remote", "add", "z", f"s3+zip://{bucket}/r"], repo, e)
    r = run(["git", "push", "z", "main"], repo, e, check=False)
    assert r.returncode != 0
    assert "s3+zip" in r.stderr


def test_nonce_unique_per_encryption(tmp_path, env, keyfile):
    from git_remote_s3.crypto import Crypter

    c = Crypter(keyfile.read_text())
    src = tmp_path / "s"
    src.write_bytes(b"same content")
    a, b = tmp_path / "a", tmp_path / "b"
    c.encrypt_file(str(src), str(a))
    c.encrypt_file(str(src), str(b))
    assert a.read_bytes() != b.read_bytes()
    assert a.read_bytes()[: len(HEADER)] == HEADER
