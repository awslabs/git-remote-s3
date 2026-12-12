import pytest

ENV_VARS = (
    "GIT_REMOTE_S3_KEY",
    "GIT_REMOTE_S3_KEY_FILE",
    "GIT_REMOTE_S3_ALLOW_PLAINTEXT",
    "GIT_REMOTE_S3_REQUIRE_ENCRYPTION",
)


@pytest.fixture(autouse=True)
def _isolated_encryption_env(monkeypatch):
    """Keep the tests independent of encryption settings in the caller's shell.

    Tests that need a variable set it themselves through monkeypatch.
    """
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)
