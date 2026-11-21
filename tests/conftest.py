import keyring
import keyring.backend
import keyring.errors
import pytest


class MemoryKeyring(keyring.backend.KeyringBackend):
    """In-memory stand-in for the macOS Keychain."""

    priority = 1

    def __init__(self):
        super().__init__()
        self.items = {}

    def get_password(self, service, username):
        return self.items.get((service, username))

    def set_password(self, service, username, password):
        self.items[(service, username)] = password

    def delete_password(self, service, username):
        if (service, username) not in self.items:
            raise keyring.errors.PasswordDeleteError("not found")
        del self.items[(service, username)]


@pytest.fixture(autouse=True)
def _log_to_tmp(tmp_path, monkeypatch):
    """Keep test runs out of data/logs/, and on the fake Keychain unless a test opts in."""
    monkeypatch.setenv("WHOOP_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.delenv("WHOOP_TOKEN_FILE", raising=False)


@pytest.fixture(autouse=True)
def fake_keychain():
    """Tests never touch the real Keychain."""
    backend = MemoryKeyring()
    keyring.set_keyring(backend)
    return backend
