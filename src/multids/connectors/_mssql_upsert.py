"""The statements of a SQL Server upsert, shared by the async and the sync connector.

:func:`upsert_steps` is a generator that yields one :class:`Step` at a time. The connector runs it and sends the result
back, or throws the error into the generator.
"""

from __future__ import annotations

from typing import Any, Callable, Generator, Iterable, Mapping, NamedTuple, Sequence

from ..schema import group_by_columns, to_mssql_param

#: Records that are written together. If that fails, they are written one by one.
_BLOCK = 1_000
#: Keys that one statement looks up. SQL Server accepts 2,100 parameters.
_KEYS = 100
_PARAMETERS = 2_000
_SAVEPOINT = "multids_upsert"


class Step(NamedTuple):
    """One statement. ``kind`` is ``rows`` (send all rows back), ``count`` (send the row count back) or ``many``."""

    kind: str
    sql: str
    params: Sequence[Any] = ()


Steps = Generator[Step, Any, int]


class _Group:
    """The statements for records that have the same columns."""

    def __init__(
        self,
        target: str,
        columns: list[str],
        keys: Sequence[str],
        *,
        insert_only: bool,
        keep_existing: bool,
        quote: Callable[[str], str],
    ):
        self.target = target
        self.columns = columns
        self.keys = list(keys)
        self.others = [column for column in columns if column not in self.keys]
        # With only key columns there is nothing to update on conflict.
        self.insert_only = insert_only or not self.others
        self.keep_existing = keep_existing
        self.where = " AND ".join(f"{quote(column)} = ?" for column in self.keys)
        names = ", ".join(map(quote, columns))
        self.insert = f"INSERT INTO {target} ({names}) VALUES ({', '.join('?' for _ in columns)})"
        # "skip" only fills columns that are NULL in the existing row.
        value = "{0} = ISNULL({0}, ?)" if keep_existing else "{0} = ?"
        self.update = (
            f"UPDATE {target} SET {', '.join(value.format(quote(c)) for c in self.others)} WHERE {self.where}"
        )

    def one_by_one(self, records: Iterable[Mapping[str, Any]]) -> Steps:
        written = 0
        for record in records:
            values = {column: to_mssql_param(value) for column, value in record.items()}
            key = [values[column] for column in self.keys]
            if self.insert_only:
                if (yield Step("rows", f"SELECT 1 FROM {self.target} WHERE {self.where}", key)):
                    continue
            else:
                updated = yield Step("count", self.update, [values[column] for column in self.others] + key)
                if updated and updated > 0:
                    written += updated
                    continue
            written += (yield Step("count", self.insert, [values[column] for column in self.columns])) or 0
        return written

    def _count_rows(self, records: Sequence[Mapping[str, Any]]) -> Generator[Step, Any, list[int]]:
        """Return how many rows of the table have the key of each record, and lock these rows until the commit."""
        counts = [0] * len(records)
        size = max(1, min(_KEYS, _PARAMETERS // len(self.keys)))
        for start in range(0, len(records), size):
            part = records[start : start + size]
            # One lookup per key compares it exactly as the UPDATE does, with its types and collation.
            sql = " UNION ALL ".join(
                f"SELECT {position}, COUNT(*) FROM {self.target} WITH (UPDLOCK) WHERE {self.where}"
                for position in range(len(part))
            )
            params = [to_mssql_param(record[column]) for record in part for column in self.keys]
            for position, count in (yield Step("rows", sql, params)):
                counts[start + position] = count
        return counts

    def together(self, records: Iterable[Mapping[str, Any]], convert: Callable[[Any], Any]) -> Steps:
        """Write all records with one UPDATE and one INSERT. Repeated keys need another round."""
        written = 0
        saved = False
        for part in _distinct(records, self.keys):
            counts = yield from self._count_rows(part)
            if not saved:  # The lookup started the transaction that a savepoint needs.
                saved = True
                yield Step("count", f"SAVE TRANSACTION {_SAVEPOINT}")
            new = [record for record, count in zip(part, counts) if not count]
            old = [record for record, count in zip(part, counts) if count]
            if old and not self.insert_only:
                order = self.others + self.keys
                yield Step("many", self.update, [tuple(convert(record[c]) for c in order) for record in old])
                written += sum(counts)
            if new:
                yield Step("many", self.insert, [tuple(convert(record[c]) for c in self.columns) for record in new])
                written += len(new)
        return written


def _distinct(records: Iterable[Mapping[str, Any]], keys: Sequence[str]) -> list[list[Mapping[str, Any]]]:
    """Split records so that no part has the same key twice. The records of one key keep their order."""
    seen: dict[Any, int] = {}
    parts: list[list[Mapping[str, Any]]] = []
    for record in records:
        key = tuple(to_mssql_param(record[column]) for column in keys)
        position = seen.get(key, 0)
        seen[key] = position + 1
        if position == len(parts):
            parts.append([])
        parts[position].append(record)
    return parts


def upsert_steps(
    target: str,
    records: Iterable[Mapping[str, Any]],
    conflict_columns: Sequence[str],
    *,
    insert_only: bool,
    keep_existing: bool,
    quote: Callable[[str], str],
    convert: Callable[[Any], Any],
) -> Steps:
    """Write ``records`` in order and return the number of written rows.

    ``convert`` prepares the values of ``many`` steps for the driver.
    """
    written = 0
    for columns, rows in group_by_columns(records):
        group = _Group(
            target,
            columns,
            conflict_columns or columns,
            insert_only=insert_only,
            keep_existing=keep_existing,
            quote=quote,
        )
        for start in range(0, len(rows), _BLOCK):
            block = rows[start : start + _BLOCK]
            # Few records are not worth the lookup.
            if keep_existing or len(block) < 3:
                written += yield from group.one_by_one(block)
            else:
                written += yield from _with_fallback(group, block, convert)
    return written


def _with_fallback(group: _Group, block: Sequence[Mapping[str, Any]], convert: Callable[[Any], Any]) -> Steps:
    """Write a block together. If that fails, undo it and write its records one by one.

    This covers keys that only the database considers equal, such as ``a`` and ``A``, rows that another program
    inserted meanwhile, and values that the driver cannot send as a block. An invalid record raises its own error.
    """
    steps = group.together(block, convert)
    changed = False
    try:
        step = next(steps)
        while True:
            changed = changed or step.kind == "many"
            step = steps.send((yield step))
    except StopIteration as done:
        return done.value
    except Exception as exc:
        if changed:
            try:
                yield Step("count", f"ROLLBACK TRANSACTION {_SAVEPOINT}")
            except Exception:  # The whole transaction is gone, so the records before this block are, too.
                raise exc from None
    return (yield from group.one_by_one(block))
