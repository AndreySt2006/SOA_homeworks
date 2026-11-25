"""clickhouse_connect-like client on embedded chdb; {name:Type} parameters are inlined as literals."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from chdb import session as chs

_PARAM_RE = re.compile(r"\{(\w+):([^}]+)\}")


def literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, datetime):
        return "'" + value.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "'"
    if isinstance(value, date):
        return f"'{value.isoformat()}'"
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(literal(v) for v in value) + "]"
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def bind(sql: str, params: dict | None) -> str:
    params = params or {}

    def repl(m: re.Match) -> str:
        name, typ = m.group(1), m.group(2)
        if name not in params:
            return m.group(0)
        if typ == "Identifier":
            return str(params[name])
        return f"CAST({literal(params[name])} AS {typ})"

    return _PARAM_RE.sub(repl, sql)


def convert(value: Any, typ: str) -> Any:
    if value is None:
        return None
    base = typ.removeprefix("Nullable(").removesuffix(")") if typ.startswith("Nullable(") else typ
    if base == "Date" or base == "Date32":
        return date.fromisoformat(value)
    if base.startswith("DateTime"):
        return datetime.fromisoformat(value)
    if base.startswith(("UInt", "Int")) and isinstance(value, str):
        return int(value)
    return value


@dataclass
class Result:
    column_names: list[str]
    result_rows: list[tuple]


class ChdbClient:
    def __init__(self, path: str) -> None:
        self.sess = chs.Session(path)

    def _run(self, sql: str, fmt: str = "JSONCompact"):
        return self.sess.query(sql, fmt)

    def query(self, query: str, parameters: dict | None = None) -> Result:
        raw = self._run(bind(query, parameters) + " SETTINGS output_format_json_quote_64bit_integers = 0")
        data = json.loads(str(raw)) if str(raw).strip() else {"meta": [], "data": []}
        meta = data["meta"]
        rows = [tuple(convert(v, m["type"]) for v, m in zip(row, meta)) for row in data["data"]]
        return Result([m["name"] for m in meta], rows)

    def command(self, cmd: str, parameters: dict | None = None) -> None:
        self._run(bind(cmd, parameters), "CSV")

    def insert(self, table: str, data: list, column_names: list[str]) -> None:
        if not data:
            return
        values = ", ".join("(" + ", ".join(literal(v) for v in row) + ")" for row in data)
        self._run(f"INSERT INTO {table} ({', '.join(column_names)}) VALUES {values}", "CSV")
