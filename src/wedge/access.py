"""Scoped identities for the loopback native desk API."""

from dataclasses import dataclass
from hashlib import sha256
from hmac import compare_digest
from json import loads

from aiohttp import web

from .scenario import BOOKS, BOT_REFERENCES

FIRM_BOOKS = (*BOOKS, *BOT_REFERENCES)
BOOK_IDS = frozenset(book for book, *_ in FIRM_BOOKS)
PM_BOOKS = {
    pm: frozenset(book for book, owner, *_ in FIRM_BOOKS if owner == pm)
    for _, pm, *_ in FIRM_BOOKS
}
IDENTITY = web.RequestKey("desk_identity")


@dataclass(frozen=True)
class Principal:
    role: str
    name: str
    books: frozenset[str]

    def check(self, book, *, write=False):
        if book not in self.books or (
            write and self.role not in {"pm", "trader", "local"}
        ):
            raise web.HTTPForbidden(
                text="Book or action is outside this identity's scope."
            )

    def request_key(self, key):
        if self.role == "local" or key is None:
            return key
        return sha256(f"{self.role}:{self.name}:{key}".encode()).hexdigest()


LOCAL = Principal("local", "local", BOOK_IDS)


def desk_access(config):
    grants = {}
    if isinstance(config, str):
        config = loads(config)
    for token, spec in (config or {}).items():
        if len(token) < 32 or not token.isascii():
            raise ValueError(
                "Desk bearer tokens must have at least 32 ASCII characters."
            )
        role = spec["role"]
        name = spec.get("name", role)
        if role == "pm":
            books = PM_BOOKS[name]
        elif role in {"cro", "ops"}:
            books = BOOK_IDS if role == "cro" else frozenset()
        else:
            raise ValueError("Desk role must be pm, cro or ops.")
        grants[token.encode()] = Principal(role, name, books)

    @web.middleware
    async def authenticate(request, handler):
        if request.path == "/market-snapshot":
            return await handler(request)
        principal = LOCAL
        if grants:
            auth = request.headers.get("Authorization", "").encode()
            principal = next(
                (
                    identity
                    for token, identity in grants.items()
                    if compare_digest(auth, b"Bearer " + token)
                ),
                None,
            )
            if principal is None:
                raise web.HTTPUnauthorized(headers={"WWW-Authenticate": "Bearer"})
        request[IDENTITY] = principal
        return await handler(request)

    return authenticate
