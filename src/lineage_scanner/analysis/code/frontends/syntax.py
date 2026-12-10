"""Per-language lexical syntax profiles and callee normalisation."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final

from lineage_scanner.discovery.languages import Language

_DOUBLE: Final = r'"(?:[^"\\\n]|\\.)*"'
_SINGLE: Final = r"'(?:[^'\\\n]|\\.)*'"
_CHAR: Final = r"'(?:[^'\\\n]|\\(?:u\{?[0-9a-fA-F]+\}?|x[0-9a-fA-F]{2}|.))'"
_TRIPLE_DOUBLE: Final = r'"""[\s\S]*?"""'
_TRIPLE_SINGLE: Final = r"'''[\s\S]*?'''"
_BACKTICK: Final = r"`(?:[^`\\]|\\.)*`"
_CSHARP_VERBATIM: Final = r'\$?@\$?"(?:[^"]|"")*"'
_CSHARP_INTERPOLATED: Final = r'\$"(?:[^"\\\n]|\\.)*"'
_RUST_RAW: Final = r'r#+"[\s\S]*?"#+|r"[^"]*"'
_LUA_LONG: Final = r"\[(?P<lua_s>=*)\[[\s\S]*?\](?P=lua_s)\]"

_C_COMMENTS: Final = r"//[^\n]*|/\*[\s\S]*?\*/"
_HASH_COMMENT: Final = r"#[^\n]*"
_DASH_COMMENT: Final = r"--[^\n]*"


@dataclass(frozen=True, slots=True)
class SyntaxProfile:
    """Regex fragments describing comments and string literals of a language."""

    comments: str
    strings: tuple[str, ...]
    discard: tuple[str, ...] = ()
    interpolations: tuple[tuple[str, str], ...] = ()
    assignment_ops: tuple[str, ...] = ("=", ":=")


_DOLLAR_INTERP: Final = ((r"\$\{([^}]*)\}", r"{\1}"), (r"\$([A-Za-z_]\w*)", r"{\1}"))
_JS_INTERP: Final = ((r"\$\{([^}]*)\}", r"{\1}"),)
_RUBY_INTERP: Final = ((r"#\{([^}]*)\}", r"{\1}"),)
_SWIFT_INTERP: Final = ((r"\\\(([^)]*)\)", r"{\1}"),)

_C_LIKE: Final = SyntaxProfile(_C_COMMENTS, (_TRIPLE_DOUBLE, _DOUBLE), discard=(_CHAR,))
_PROFILES: Final[dict[Language, SyntaxProfile]] = {
    Language.JAVA: _C_LIKE,
    Language.C: _C_LIKE,
    Language.CPP: SyntaxProfile(_C_COMMENTS, (r'R"\((?:[\s\S]*?)\)"', _DOUBLE), discard=(_CHAR,)),
    Language.CSHARP: SyntaxProfile(
        _C_COMMENTS, (_TRIPLE_DOUBLE, _CSHARP_VERBATIM, _CSHARP_INTERPOLATED, _DOUBLE), discard=(_CHAR,)
    ),
    Language.FSHARP: SyntaxProfile(r"//[^\n]*|\(\*[\s\S]*?\*\)", (_TRIPLE_DOUBLE, _DOUBLE)),
    Language.VBNET: SyntaxProfile(r"'[^\n]*|\bREM\b[^\n]*", (r'"(?:[^"\n]|"")*"',)),
    Language.KOTLIN: SyntaxProfile(_C_COMMENTS, (_TRIPLE_DOUBLE, _DOUBLE), (_CHAR,), _DOLLAR_INTERP),
    Language.SCALA: SyntaxProfile(_C_COMMENTS, (_TRIPLE_DOUBLE, _DOUBLE), (_CHAR,), _DOLLAR_INTERP),
    Language.GROOVY: SyntaxProfile(
        _C_COMMENTS, (_TRIPLE_DOUBLE, _TRIPLE_SINGLE, _DOUBLE, _SINGLE), interpolations=_DOLLAR_INTERP
    ),
    Language.SWIFT: SyntaxProfile(_C_COMMENTS, (_TRIPLE_DOUBLE, _DOUBLE), interpolations=_SWIFT_INTERP),
    Language.DART: SyntaxProfile(
        _C_COMMENTS, (_TRIPLE_DOUBLE, _TRIPLE_SINGLE, _DOUBLE, _SINGLE), interpolations=_DOLLAR_INTERP
    ),
    Language.GO: SyntaxProfile(_C_COMMENTS, (_BACKTICK, _DOUBLE), discard=(_CHAR,)),
    Language.RUST: SyntaxProfile(_C_COMMENTS, (_RUST_RAW, _DOUBLE), discard=(_CHAR,)),
    Language.JAVASCRIPT: SyntaxProfile(_C_COMMENTS, (_BACKTICK, _DOUBLE, _SINGLE), interpolations=_JS_INTERP),
    Language.TYPESCRIPT: SyntaxProfile(_C_COMMENTS, (_BACKTICK, _DOUBLE, _SINGLE), interpolations=_JS_INTERP),
    Language.PHP: SyntaxProfile(rf"{_C_COMMENTS}|#(?!\[)[^\n]*", (_DOUBLE, _SINGLE), interpolations=_DOLLAR_INTERP),
    Language.PYTHON: SyntaxProfile(_HASH_COMMENT, (_TRIPLE_DOUBLE, _TRIPLE_SINGLE, _DOUBLE, _SINGLE)),
    Language.RUBY: SyntaxProfile(
        rf"{_HASH_COMMENT}|^=begin[\s\S]*?^=end", (_DOUBLE, _SINGLE), interpolations=_RUBY_INTERP
    ),
    Language.R: SyntaxProfile(_HASH_COMMENT, (_DOUBLE, _SINGLE), assignment_ops=("=", "<-", "<<-")),
    Language.JULIA: SyntaxProfile(
        r"#=[\s\S]*?=#|#[^\n]*", (_TRIPLE_DOUBLE, _DOUBLE), discard=(_CHAR,), interpolations=_DOLLAR_INTERP
    ),
    Language.PERL: SyntaxProfile(_HASH_COMMENT, (_DOUBLE, _SINGLE), interpolations=_DOLLAR_INTERP),
    Language.SHELL: SyntaxProfile(_HASH_COMMENT, (_DOUBLE, _SINGLE), interpolations=_DOLLAR_INTERP),
    Language.POWERSHELL: SyntaxProfile(
        r"<#[\s\S]*?#>|#[^\n]*", (r'@"[\s\S]*?"@', _DOUBLE, _SINGLE), interpolations=_DOLLAR_INTERP
    ),
    Language.ELIXIR: SyntaxProfile(_HASH_COMMENT, (_TRIPLE_DOUBLE, _DOUBLE), interpolations=_RUBY_INTERP),
    Language.LUA: SyntaxProfile(r"--\[(?P<lua_c>=*)\[[\s\S]*?\](?P=lua_c)\]|--[^\n]*", (_LUA_LONG, _DOUBLE, _SINGLE)),
    Language.HASKELL: SyntaxProfile(r"\{-[\s\S]*?-\}|--[^\n]*", (_DOUBLE,), discard=(_CHAR,)),
    Language.CLOJURE: SyntaxProfile(r";[^\n]*", (_DOUBLE,)),
    Language.MATLAB: SyntaxProfile(r"%\{[\s\S]*?%\}|%[^\n]*", (_DOUBLE, r"(?<![\w)\]}'])'(?:[^'\n]|'')*'")),
    Language.SAS: SyntaxProfile(r"/\*[\s\S]*?\*/|^\s*\*[^;]*;", (_DOUBLE, _SINGLE)),
    Language.Q: SyntaxProfile(r"^/[^\n]*|(?<=\s)/[^\n]*", (_DOUBLE,)),
    Language.SQL: SyntaxProfile(rf"{_DASH_COMMENT}|/\*[\s\S]*?\*/", (_SINGLE,)),
}
DEFAULT_PROFILE: Final = SyntaxProfile(rf"{_C_COMMENTS}|{_HASH_COMMENT}", (_TRIPLE_DOUBLE, _DOUBLE, _SINGLE))


def profile_for(language: Language | str) -> SyntaxProfile:
    try:
        return _PROFILES.get(Language(language), DEFAULT_PROFILE)
    except ValueError:
        return DEFAULT_PROFILE


NON_CALL_KEYWORDS: Final = frozenset(
    {
        "if", "for", "while", "switch", "catch", "return", "function", "sizeof", "typeof", "elif",
        "when", "match", "foreach", "using", "lock", "fixed", "synchronized", "with", "assert",
        "and", "or", "not", "in", "func", "fn", "def", "do", "else", "try", "case", "until",
        "unless", "throw", "await", "yield", "lambda", "new", "delete", "void", "super", "this",
        "elseif", "elsif", "select", "where", "from", "defer", "go", "loop",
    }
)  # fmt: skip

_GENERIC_ARGS: Final = re.compile(r"(?:::)?<[^<>()]*(?:<[^<>()]*>[^<>()]*)*>")
_CONNECTORS: Final = re.compile(r"\s*(?:\?\.|!!\.|::|->|\\|\.)\s*")
_PREFIXES: Final = re.compile(r"^(?:new|await|async|yield|return|go|defer)\s+")


def normalize_callee(raw: str) -> str:
    """Normalise a callee across languages.

    ``new SqlCommand`` -> ``SqlCommand``; ``conn.Query<Trade>`` -> ``conn.Query``;
    ``sqlx::query!`` -> ``sqlx.query``; ``$pdo->query`` -> ``$pdo.query``.
    """
    text = _PREFIXES.sub("", raw.strip())
    text = _GENERIC_ARGS.sub("", text)
    text = _CONNECTORS.sub(".", text)
    text = text.replace("!", "").replace("?", "")
    return re.sub(r"\s+", "", text).strip(".")


def unescape(value: str) -> str:
    """Resolve the common backslash escapes in a string literal body."""
    if "\\" not in value:
        return value
    replacements = {"n": "\n", "t": "\t", "r": "\r", "\\": "\\", '"': '"', "'": "'", "`": "`", "$": "$"}
    return re.sub(r"\\(.)", lambda m: replacements.get(m.group(1), "\\" + m.group(1)), value)


def literal_body(token: str) -> str:
    """Strip quotes / prefixes from a raw string token."""
    for opener, closer in (('"""', '"""'), ("'''", "'''")):
        if token.startswith(opener) and token.endswith(closer) and len(token) >= 6:
            return token[3:-3]
    raw_rust = re.match(r'^r(#*)"([\s\S]*)"\1$', token)
    if raw_rust:
        return raw_rust.group(2)
    cpp_raw = re.match(r'^R"\(([\s\S]*)\)"$', token)
    if cpp_raw:
        return cpp_raw.group(1)
    lua_long = re.match(r"^\[(=*)\[([\s\S]*)\]\1\]$", token)
    if lua_long:
        return lua_long.group(2)
    if token.startswith('@"') and token.endswith('"@'):
        return token[2:-2]
    prefixed = re.match(r'^(?:[A-Za-z]{1,3}|u8)(?=["\'`])', token)
    if prefixed and not token.startswith(("r#", 'R"(')):
        return literal_body(token[prefixed.end() :])
    stripped = token.lstrip("$@")
    if len(stripped) >= 2 and stripped[0] == stripped[-1] and stripped[0] in "\"'`":
        body = stripped[1:-1]
        if token.startswith(("@", "$@")) or "@" in token[:2]:
            return body.replace('""', '"')
        return unescape(body)
    return token
