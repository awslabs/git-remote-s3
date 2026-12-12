# SPDX-License-Identifier: Apache-2.0
"""Client-side encryption of bundle objects.

On-disk format of an encrypted object (format version 1)::

    offset 0   8 bytes   magic   b"GRS3ENC\\n"
    offset 8   1 byte    format version (0x01)
    offset 9   ...       age v1 stream (https://age-encryption.org/v1)

The age stream is produced by the ``pyrage`` library (Rust ``age`` crate). It
uses a fresh random file key and a fresh random 16-byte nonce for every
encryption, derives the payload key with HKDF-SHA256 and encrypts the data in
64 KiB chunks with ChaCha20-Poly1305 (AEAD). Every chunk carries a tag and the
final chunk is flagged, so corruption, tampering and truncation are detected.
No cryptographic primitive is implemented in this project.

The secret is an age X25519 identity (``AGE-SECRET-KEY-1...``). Objects are
encrypted to the matching public recipient and decrypted with the identity.

Encryption is optional. It is enabled when ``GIT_REMOTE_S3_KEY_FILE`` or
``GIT_REMOTE_S3_KEY`` is set. Without a key, objects are stored and read as
plain git bundles. Setting ``GIT_REMOTE_S3_REQUIRE_ENCRYPTION=1`` makes a
missing key an error instead, so plaintext can never be written by accident.
"""

import os
import stat
from typing import Optional

MAGIC = b"GRS3ENC\n"
FORMAT_VERSION = 1
HEADER = MAGIC + bytes([FORMAT_VERSION])
HEADER_LEN = len(HEADER)

ENV_KEY = "GIT_REMOTE_S3_KEY"
ENV_KEY_FILE = "GIT_REMOTE_S3_KEY_FILE"
ENV_ALLOW_PLAINTEXT = "GIT_REMOTE_S3_ALLOW_PLAINTEXT"
ENV_REQUIRE_ENCRYPTION = "GIT_REMOTE_S3_REQUIRE_ENCRYPTION"

INSTALL_HINT = "pip install 'git-remote-s3[encryption]'"

BUNDLE_MAGICS = (b"# v2 git bundle", b"# v3 git bundle")


class CryptoError(Exception):
    """Any encryption related failure. The message is safe to show to users."""


def _load_pyrage():
    """Import pyrage lazily: it is only needed when encryption is used."""
    try:
        import pyrage
        from pyrage import x25519
    except ImportError:
        raise CryptoError(
            "encryption needs the 'pyrage' package, which is not installed. "
            f"Install it with: {INSTALL_HINT}"
        )
    return pyrage, x25519


def _env_flag(name: str) -> bool:
    return os.environ.get(name, "").lower() in ("1", "true", "yes")


def allow_plaintext() -> bool:
    return _env_flag(ENV_ALLOW_PLAINTEXT)


def require_encryption() -> bool:
    """Strict mode. An unrecognised non-empty value is an error rather than
    silently switching the protection off."""
    value = os.environ.get(ENV_REQUIRE_ENCRYPTION, "").strip().lower()
    if value in ("1", "true", "yes"):
        return True
    if value in ("", "0", "false", "no"):
        return False
    raise CryptoError(
        f"invalid value for {ENV_REQUIRE_ENCRYPTION}: use 1 to enable "
        "strict mode or 0 (or unset) to disable it"
    )


def generate_identity_string() -> str:
    _, x25519 = _load_pyrage()
    return str(x25519.Identity.generate())


def write_new_key_file(path: str) -> None:
    """Create a new key file with mode 0600. Refuses to overwrite."""
    path = os.path.expanduser(path)
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, mode=0o700, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        raise CryptoError(f"{path} already exists; refusing to overwrite a key")
    except OSError as e:
        raise CryptoError(f"cannot create key file {path}: {e.strerror}")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(generate_identity_string() + "\n")
        os.chmod(path, 0o600)
    except BaseException as e:
        # never leave an empty or partial key file behind
        _rm(path)
        if isinstance(e, OSError):
            raise CryptoError(f"cannot write key file {path}: {e.strerror}")
        raise


class Crypter:
    """Holds the identity and encrypts / decrypts bundle files."""

    def __init__(self, identity_str: str):
        self._pyrage, x25519 = _load_pyrage()
        try:
            self._identity = x25519.Identity.from_str(identity_str.strip())
        except Exception:
            # never include the key material in the message
            raise CryptoError("the encryption key is not a valid age secret key")
        self._recipient = self._identity.to_public()

    @classmethod
    def from_env(cls) -> Optional["Crypter"]:
        """Build a Crypter from the environment.

        Returns None when no key is configured (plaintext, as without this
        feature), unless ``GIT_REMOTE_S3_REQUIRE_ENCRYPTION`` is set, in which
        case a missing key raises CryptoError (fail closed).
        """
        strict = require_encryption()  # also validates the value
        key = os.environ.get(ENV_KEY)
        key_file = os.environ.get(ENV_KEY_FILE)
        if key and key_file:
            raise CryptoError(
                f"both {ENV_KEY} and {ENV_KEY_FILE} are set; set only one"
            )
        if key_file:
            path = os.path.expanduser(key_file)
            try:
                mode = os.stat(path).st_mode
                if os.name == "posix" and mode & (stat.S_IRWXG | stat.S_IRWXO):
                    raise CryptoError(
                        f"key file {path} is accessible by group/others; run chmod 600"
                    )
                with open(path, "r") as f:
                    key = f.read()
            except OSError as e:
                raise CryptoError(f"cannot read key file {path}: {e.strerror}")
            if not key.strip():
                # an explicitly configured but empty key must not silently
                # fall back to plaintext
                raise CryptoError(f"key file {path} is empty")
        if key:
            return cls(key)
        if strict:
            raise CryptoError(
                f"{ENV_REQUIRE_ENCRYPTION} is set but no encryption key is "
                f"configured. Run 'git-s3 keygen' and set {ENV_KEY_FILE} "
                f"(or {ENV_KEY})"
            )
        return None

    def encrypt_file(self, src_path: str, dst_path: str) -> None:
        try:
            with open(src_path, "rb") as src, open(dst_path, "wb") as dst:
                dst.write(HEADER)
                self._pyrage.encrypt_io(src, dst, [self._recipient])
        except Exception as e:
            raise CryptoError(f"encryption failed: {type(e).__name__}")

    def decrypt_file(self, src_path: str, dst_path: str) -> None:
        """Decrypt src into dst. Plaintext bundles are accepted only when
        GIT_REMOTE_S3_ALLOW_PLAINTEXT is set and strict mode
        (GIT_REMOTE_S3_REQUIRE_ENCRYPTION) is off. dst is removed on any
        failure."""
        try:
            with open(src_path, "rb") as src:
                head = src.read(HEADER_LEN)
                if head == HEADER:
                    with open(dst_path, "wb") as dst:
                        self._pyrage.decrypt_io(src, dst, [self._identity])
                    return
                if head.startswith(MAGIC):
                    raise CryptoError(
                        f"unsupported encrypted format version {head[len(MAGIC):]!r}; "
                        "upgrade git-remote-s3"
                    )
            if any(head.startswith(m[:HEADER_LEN]) for m in BUNDLE_MAGICS):
                if require_encryption():
                    raise CryptoError(
                        "remote object is NOT encrypted and "
                        f"{ENV_REQUIRE_ENCRYPTION} is set; refusing to read it"
                    )
                if not allow_plaintext():
                    raise CryptoError(
                        "remote object is NOT encrypted (legacy plaintext bundle); "
                        f"set {ENV_ALLOW_PLAINTEXT}=1 to read it anyway"
                    )
                os.replace(src_path, dst_path)
                return
            raise CryptoError("remote object has an unknown format")
        except CryptoError:
            _rm(dst_path)
            raise
        except Exception as e:
            _rm(dst_path)
            raise CryptoError(
                "decryption failed (wrong key, or the object was corrupted or "
                f"tampered with): {type(e).__name__}"
            )


def _rm(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass
