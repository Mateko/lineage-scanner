"""Language detection by file name, extension and shebang."""

from __future__ import annotations

import re
from enum import StrEnum
from pathlib import PurePath
from typing import Final


class Language(StrEnum):
    PYTHON = "python"
    NOTEBOOK = "notebook"
    SQL = "sql"
    JAVA = "java"
    SCALA = "scala"
    KOTLIN = "kotlin"
    GROOVY = "groovy"
    JAVASCRIPT = "javascript"
    TYPESCRIPT = "typescript"
    GO = "go"
    CSHARP = "csharp"
    FSHARP = "fsharp"
    VBNET = "vbnet"
    RUST = "rust"
    RUBY = "ruby"
    PHP = "php"
    R = "r"
    JULIA = "julia"
    MATLAB = "matlab"
    C = "c"
    CPP = "cpp"
    SWIFT = "swift"
    DART = "dart"
    PERL = "perl"
    LUA = "lua"
    ELIXIR = "elixir"
    HASKELL = "haskell"
    CLOJURE = "clojure"
    Q = "q"
    SAS = "sas"
    SHELL = "shell"
    POWERSHELL = "powershell"
    YAML = "yaml"
    JSON = "json"
    TOML = "toml"
    INI = "ini"
    PROPERTIES = "properties"
    DOTENV = "dotenv"
    XML = "xml"
    HCL = "hcl"


#: Languages handled by the generic code (call-site) analysis.
PROGRAMMING_LANGUAGES: Final = frozenset(
    {
        Language.PYTHON, Language.JAVA, Language.SCALA, Language.KOTLIN, Language.GROOVY,
        Language.JAVASCRIPT, Language.TYPESCRIPT, Language.GO, Language.CSHARP, Language.FSHARP,
        Language.VBNET, Language.RUST, Language.RUBY, Language.PHP, Language.R, Language.JULIA,
        Language.MATLAB, Language.C, Language.CPP, Language.SWIFT, Language.DART, Language.PERL,
        Language.LUA, Language.ELIXIR, Language.HASKELL, Language.CLOJURE, Language.Q,
        Language.SAS, Language.POWERSHELL,
    }
)  # fmt: skip

CONFIG_LANGUAGES: Final = frozenset(
    {
        Language.YAML, Language.JSON, Language.TOML, Language.INI, Language.PROPERTIES,
        Language.DOTENV, Language.XML,
    }
)  # fmt: skip

_EXTENSIONS: Final[dict[str, Language]] = {
    ".py": Language.PYTHON, ".pyw": Language.PYTHON,
    ".ipynb": Language.NOTEBOOK,
    ".sql": Language.SQL, ".hql": Language.SQL, ".ddl": Language.SQL, ".dml": Language.SQL,
    ".pgsql": Language.SQL, ".psql": Language.SQL, ".plsql": Language.SQL, ".pls": Language.SQL,
    ".pks": Language.SQL, ".pkb": Language.SQL, ".tsql": Language.SQL, ".bteq": Language.SQL,
    ".prql": Language.SQL, ".spark": Language.SQL, ".snowsql": Language.SQL,
    ".java": Language.JAVA, ".scala": Language.SCALA, ".sc": Language.SCALA,
    ".kt": Language.KOTLIN, ".kts": Language.KOTLIN, ".groovy": Language.GROOVY,
    ".gradle": Language.GROOVY,
    ".js": Language.JAVASCRIPT, ".mjs": Language.JAVASCRIPT, ".cjs": Language.JAVASCRIPT,
    ".jsx": Language.JAVASCRIPT, ".ts": Language.TYPESCRIPT, ".tsx": Language.TYPESCRIPT,
    ".mts": Language.TYPESCRIPT, ".cts": Language.TYPESCRIPT,
    ".go": Language.GO, ".cs": Language.CSHARP, ".fs": Language.FSHARP, ".fsx": Language.FSHARP,
    ".vb": Language.VBNET, ".rs": Language.RUST, ".rb": Language.RUBY, ".rake": Language.RUBY,
    ".php": Language.PHP, ".r": Language.R, ".rmd": Language.R, ".jl": Language.JULIA,
    ".m": Language.MATLAB, ".c": Language.C, ".h": Language.C, ".cpp": Language.CPP,
    ".cc": Language.CPP, ".cxx": Language.CPP, ".hpp": Language.CPP, ".hh": Language.CPP,
    ".swift": Language.SWIFT, ".dart": Language.DART, ".pl": Language.PERL, ".pm": Language.PERL,
    ".lua": Language.LUA, ".ex": Language.ELIXIR, ".exs": Language.ELIXIR,
    ".hs": Language.HASKELL, ".clj": Language.CLOJURE, ".cljs": Language.CLOJURE,
    ".q": Language.Q, ".k": Language.Q, ".sas": Language.SAS,
    ".sh": Language.SHELL, ".bash": Language.SHELL, ".zsh": Language.SHELL, ".ksh": Language.SHELL,
    ".ps1": Language.POWERSHELL, ".psm1": Language.POWERSHELL,
    ".yaml": Language.YAML, ".yml": Language.YAML, ".json": Language.JSON,
    ".jsonc": Language.JSON, ".toml": Language.TOML, ".ini": Language.INI, ".cfg": Language.INI,
    ".conf": Language.INI, ".properties": Language.PROPERTIES, ".env": Language.DOTENV,
    ".xml": Language.XML, ".tf": Language.HCL, ".tfvars": Language.HCL, ".hcl": Language.HCL,
}  # fmt: skip

_FILENAMES: Final[dict[str, Language]] = {
    "jenkinsfile": Language.GROOVY,
    "rakefile": Language.RUBY,
    "gemfile": Language.RUBY,
    ".env": Language.DOTENV,
}

_SHEBANG: Final = re.compile(r"^#!\s*(?:/usr/bin/env\s+(?:-S\s+)?)?\S*?(?P<exe>[\w.+\-]+)(?:\s|$)")
_SHEBANG_LANGS: Final[dict[str, Language]] = {
    "python": Language.PYTHON, "python3": Language.PYTHON, "bash": Language.SHELL,
    "sh": Language.SHELL, "zsh": Language.SHELL, "ksh": Language.SHELL, "node": Language.JAVASCRIPT,
    "deno": Language.TYPESCRIPT, "ruby": Language.RUBY, "perl": Language.PERL,
    "rscript": Language.R, "julia": Language.JULIA, "php": Language.PHP, "pwsh": Language.POWERSHELL,
    "scala": Language.SCALA, "groovy": Language.GROOVY, "kotlin": Language.KOTLIN,
}  # fmt: skip


def detect_language(path: PurePath, first_line: str = "") -> Language | None:
    """Detect the language of ``path``; ``first_line`` enables shebang detection."""
    name = path.name.lower()
    if name in _FILENAMES:
        return _FILENAMES[name]
    if name.startswith(".env.") or name.endswith(".env"):
        return Language.DOTENV
    if name.endswith(".tf.json"):
        return Language.JSON
    language = _EXTENSIONS.get(path.suffix.lower())
    if language is not None:
        return language
    if first_line.startswith("#!"):
        match = _SHEBANG.match(first_line)
        if match:
            return _SHEBANG_LANGS.get(match.group("exe").lower().rstrip("0123456789."))
    return None
