"""Encryption at rest for connection secrets (dev: Fernet derived from SECRET_KEY).

Phase 5 replaces this with a Vault adapter behind the same interface.
"""

from __future__ import annotations

import base64
import hashlib

from cryptography.fernet import Fernet, InvalidToken


class SecretStore:
    def encrypt(self, value: str) -> str:
        raise NotImplementedError

    def decrypt(self, token: str) -> str:
        raise NotImplementedError


class FernetSecretStore(SecretStore):
    def __init__(self, secret_key: str) -> None:
        key = base64.urlsafe_b64encode(hashlib.sha256(secret_key.encode("utf-8")).digest())
        self._fernet = Fernet(key)

    def encrypt(self, value: str) -> str:
        return self._fernet.encrypt(value.encode("utf-8")).decode("ascii")

    def decrypt(self, token: str) -> str:
        try:
            return self._fernet.decrypt(token.encode("ascii")).decode("utf-8")
        except InvalidToken as exc:
            raise ValueError("cannot decrypt secret") from exc


def get_secret_store() -> SecretStore:
    from app.core.config import get_settings

    return FernetSecretStore(get_settings().secret_key)
