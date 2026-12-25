"""Named ``:name`` placeholders for drivers that use another style.

The MySQL connectors get named placeholders from SQLAlchemy, which also looks for
them inside strings; :func:`escape_colons` prevents that. The PostgreSQL and SQL
Server connectors translate them here, so the same query works everywhere.
"""

from __future__ import annotations

import re
from typing import Any, Mapping, Sequence

#: Driver styles: ``$1`` (asyncpg), ``%(name)s`` (psycopg2) and ``?`` (pyodbc).
NUMERIC = "numeric"
FORMAT = "format"
QMARK = "qmark"

_STRINGS_AND_COMMENTS = r"""
      \b[eE]'(?:[^'\\]|\\.|'')*'            # PostgreSQL string with backslash escapes
    | '(?:[^']|'')*'                        # string
    | "(?:[^"]|"")*"                        # quoted identifier
    | --[^\n]*                              # comment
    | /\*.*?\*/                             # block comment
    | \$(?P<tag>(?:[A-Za-z_]\w*)?)\$.*?\$(?P=tag)\$  # PostgreSQL dollar-quoted string
    | ::                                    # PostgreSQL cast
"""
_NAME = r"(?<![\w:]):(?P<name>[A-Za-z_]\w*)"
_TOKENS = re.compile(f"{_STRINGS_AND_COMMENTS} | {_NAME}", re.VERBOSE | re.DOTALL)
#: SQL Server also quotes identifiers with brackets. In PostgreSQL, brackets hold array elements.
_MSSQL_TOKENS = re.compile(rf"{_STRINGS_AND_COMMENTS} | \[[^\]]*\] | {_NAME}", re.VERBOSE | re.DOTALL)

#: MySQL has backslash escapes in strings, names in backticks, and other comments.
_MYSQL_LITERALS = re.compile(
    r"""
      '(?:[^'\\]|\\.|'')*'
    | "(?:[^"\\]|\\.|"")*"
    | `(?:[^`]|``)*`
    | --(?=\s|$)[^\n]*
    | \#[^\n]*
    | /\*(?!!).*?\*/                       # not /*! ... */, which MySQL runs
    """,
    re.VERBOSE | re.DOTALL,
)
#: A colon that SQLAlchemy takes for the start of a placeholder.
_BOUND_COLON = re.compile(r"(?<![:\w\\]):(?=\w+(?![:\w]))")


def escape_colons(query: str, *, mysql: bool) -> str:
    """Escape the colons in strings, quoted names and comments, which SQLAlchemy would take for placeholders."""
    if ":" not in query:
        return query
    literals = _MYSQL_LITERALS if mysql else _TOKENS

    def escape(match: re.Match[str]) -> str:
        if match.groupdict().get("name"):
            return match[0]
        return _BOUND_COLON.sub(r"\\:", match[0])

    return literals.sub(escape, query)


def placeholder(column: str) -> str:
    """Return the name of the placeholder for a column. Columns such as ``unit price`` get another name."""
    return column if re.fullmatch(r"\w+", column) else "column_" + column.encode("utf-8").hex()


def placeholder_rows(columns: Sequence[str], rows: list[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Return rows that all have ``columns``, with the names of :func:`placeholder` as keys."""
    names = {column: placeholder(column) for column in columns}
    if all(column == name for column, name in names.items()):
        return rows
    return [{names[column]: value for column, value in row.items()} for row in rows]


def bind_params(  # noqa: C901
    query: str, params: Sequence[Any] | Mapping[str, Any] | None, named: Mapping[str, Any], style: str
) -> tuple[str, Any]:
    """Return the query and parameters in the form the driver expects.

    ``params`` holds positional values or a mapping, and ``named`` holds keyword
    arguments. When the query contains ``:name`` for one of the given names, all
    of its ``:name`` placeholders are translated. Otherwise the query is in the
    driver's own style and is returned unchanged.
    """
    values = {**params, **named} if isinstance(params, Mapping) else dict(named)
    tokens = _MSSQL_TOKENS if style == QMARK else _TOKENS
    names = [match["name"] for match in tokens.finditer(query) if match["name"]]

    if not values or not any(name in values for name in names):
        if style == NUMERIC:
            return query, [*(() if params is None or isinstance(params, Mapping) else params), *values.values()]
        if style == FORMAT:
            return query, values or params
        if values:
            raise ValueError(f"the query has no :name placeholder for {', '.join(values)}")
        return query, list(params or ())

    if params is not None and not isinstance(params, Mapping) and len(params):
        raise ValueError("pass either positional or named parameters, not both")
    missing = sorted({name for name in names if name not in values})
    if missing:
        raise ValueError(f"missing value for parameter {', '.join(missing)}")

    order = list(dict.fromkeys(names))

    def replace(match: re.Match[str]) -> str:
        name = match["name"]
        if name is None:
            return match[0].replace("%", "%%") if style == FORMAT else match[0]
        if style == NUMERIC:
            return f"${order.index(name) + 1}"
        return f"%({name})s" if style == FORMAT else "?"

    parts = []
    position = 0
    for match in tokens.finditer(query):
        between = query[position : match.start()]
        parts += [between.replace("%", "%%") if style == FORMAT else between, replace(match)]
        position = match.end()
    rest = query[position:]
    text = "".join([*parts, rest.replace("%", "%%") if style == FORMAT else rest])

    if style == NUMERIC:
        return text, [values[name] for name in order]
    if style == FORMAT:
        return text, {name: values[name] for name in order}
    return text, [values[name] for name in names]
