"""Classification of free-standing string literals.

Literals not consumed by a call rule are still valuable evidence: a JDBC URL
in a constant, an ``s3://`` prefix in a config map or an embedded SQL string
passed through three layers of helpers. They are reported as ``REFERENCE``
accesses (or analysed as SQL) with a lower confidence.
"""

from __future__ import annotations

import posixpath
import re
from dataclasses import dataclass
from enum import StrEnum
from typing import Final
from urllib.parse import urlsplit

from lineage_scanner.analysis.sql.detection import looks_like_sql
from lineage_scanner.domain.models import Dataset
from lineage_scanner.domain.naming import DatasetResolver, has_data_extension, known_scheme

_IGNORED_HOSTS: Final = (
    "w3.org", "www.w3.org", "json-schema.org", "xmlns.com", "purl.org", "schemas.xmlsoap.org",
    "schemas.microsoft.com", "schemas.android.com", "example.com", "example.org", "example.net",
    "github.com", "gitlab.com", "bitbucket.org", "stackoverflow.com", "wikipedia.org",
    "developer.mozilla.org", "mozilla.org", "apache.org", "www.apache.org", "opensource.org",
    "python.org", "docs.python.org", "pypi.org", "npmjs.com", "www.npmjs.com", "readthedocs.io",
    "readthedocs.org", "fonts.googleapis.com", "fonts.gstatic.com", "unpkg.com", "cdn.jsdelivr.net",
    "cdnjs.cloudflare.com", "gravatar.com", "twitter.com", "x.com", "linkedin.com", "youtube.com",
    "facebook.com", "img.shields.io", "badge.fury.io", "creativecommons.org", "gnu.org", "www.gnu.org",
    "maven.apache.org", "spring.io", "learn.microsoft.com", "docs.microsoft.com", "go.dev", "golang.org",
    "pkg.go.dev", "rust-lang.org", "crates.io", "docs.rs", "rubygems.org", "packagist.org",
    "nuget.org", "www.nuget.org", "jitpack.io", "repo1.maven.org", "plugins.gradle.org",
    "www.googleapis.com/auth", "accounts.google.com", "login.microsoftonline.com", "schema.org",
    "openlineage.io", "swagger.io", "xml.org", "www.xml.org", "relaxng.org", "docbook.org",
    "openapis.org", "spdx.org", "semver.org", "keepachangelog.com",
)  # fmt: skip
_STATIC_SUFFIXES: Final = (
    ".js", ".mjs", ".css", ".png", ".jpg", ".jpeg", ".gif", ".svg", ".ico", ".woff", ".woff2", ".ttf",
    ".map", ".md", ".rst", ".txt.asc", ".pdf",
)  # fmt: skip
_IGNORED_FILES: Final = frozenset(
    {
        "requirements.txt", "readme.txt", "license.txt", "robots.txt", "cmakelists.txt", "version.txt",
        "notice.txt", "changelog.txt", "package.json", "package-lock.json", "tsconfig.json",
        "jsconfig.json", "composer.json", "angular.json", "manifest.json", "launch.json",
        "settings.json", "tslint.json", ".eslintrc.json", "project.json", "global.json", "pom.xml",
        "build.xml", "log4j.xml", "log4j2.xml", "logback.xml", "logback-spring.xml", "web.xml",
        "beans.xml", "androidmanifest.xml", "app.json", "appsettings.json", "renovate.json",
        "lerna.json", "nx.json", "turbo.json", "vercel.json", "firebase.json", "babel.config.json",
        "deno.json", "bower.json", "components.json", "credentials.json", "token.json",
        "secrets.json", "keys.json", "client_secret.json", "service_account.json",
    }
)  # fmt: skip
_TOOL_FILES: Final = re.compile(r"^(?:requirements|constraints)[\w.*-]*\.txt$|^[jt]sconfig[\w.*-]*\.json$")
"""Dependency lists and compiler settings in their variants (``requirements-dev.txt``, ``tsconfig.app.json``)."""


class LiteralKind(StrEnum):
    URI = "uri"
    SQL = "sql"
    PATH = "path"


@dataclass(frozen=True, slots=True)
class LiteralFinding:
    kind: LiteralKind
    value: str
    dataset: Dataset | None = None


class LiteralClassifier:
    """Decides whether a string literal points at a data source."""

    def __init__(self, resolver: DatasetResolver) -> None:
        self._resolver = resolver

    def classify(self, value: str) -> LiteralFinding | None:
        text = value.strip()
        if len(text) < 4 or len(text) > 20_000:
            return None
        if "\n" not in text and " " not in text:
            uri = self._uri(text)
            if uri is not None:
                return uri
        elif "\n" not in text and len(text) < 512:
            connection = self._resolver.from_connection_string(text)
            if connection is not None and ";" in text:
                return LiteralFinding(LiteralKind.URI, text, connection)
        if looks_like_sql(text, strict=True):
            return LiteralFinding(LiteralKind.SQL, text)
        if self._is_data_path(text):
            dataset = self._resolver.file(text)
            return LiteralFinding(LiteralKind.PATH, text, dataset) if dataset else None
        return None

    def _uri(self, text: str) -> LiteralFinding | None:
        scheme = known_scheme(text)
        if scheme is None:
            connection = self._resolver.from_connection_string(text) if ";" in text else None
            return LiteralFinding(LiteralKind.URI, text, connection) if connection else None
        if scheme in {"http", "https"} and _ignored_url(text):
            return None
        dataset = self._resolver.from_uri(text)
        if dataset is None:
            return None
        return LiteralFinding(LiteralKind.URI, text, dataset)

    @staticmethod
    def _is_data_path(text: str) -> bool:
        if "\n" in text or len(text) > 260 or text.count(" ") > 1 or not has_data_extension(text):
            return False
        if " " in text and not any(separator in text.split(" ", 1)[0] for separator in "/\\"):
            return False  # prose or a header around a path: "e.g. /data/x.csv", "attachment; filename=x.json"
        base = posixpath.basename(text.replace("\\", "/")).lower()
        if is_tool_file(text) or (text.startswith(("*.", ".")) and "/" not in text):
            return False
        if "/" not in text and "\\" not in text and base.startswith("."):
            return False
        return "node_modules" not in text and not text.startswith(("text/", "application/", "image/"))


def is_tool_file(path: str) -> bool:
    """A file of the tools of a code base (a manifest, a lock file, compiler settings), no data it handles."""
    base = posixpath.basename(path.replace("\\", "/")).lower()
    return base in _IGNORED_FILES or bool(_TOOL_FILES.match(base))


def _ignored_url(text: str) -> bool:
    try:
        parts = urlsplit(text)
    except ValueError:
        return True
    host = (parts.hostname or "").lower()
    if not host or ("{" in host and host.startswith("{")):
        return False
    full = host + parts.path
    if any(host == h or host.endswith("." + h) or full.startswith(h) for h in _IGNORED_HOSTS):
        return True
    return parts.path.lower().endswith(_STATIC_SUFFIXES)
