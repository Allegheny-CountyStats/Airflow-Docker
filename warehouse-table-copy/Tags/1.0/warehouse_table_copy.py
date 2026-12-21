"""Copy a view or table into another table on the same SQL Server database.

All work runs inside SQL Server (SELECT INTO / INSERT ... SELECT), so no rows
pass through the container. Optional PRE_SQL runs first on the same session.
See README.md for the environment variables.
"""
# Keeps annotations as strings, so pyodbc.Cursor etc. aren't looked up at import (tests stub pyodbc)
from __future__ import annotations

import hashlib
import os
import re
import sys
import time
from typing import Mapping, Optional, TypedDict

import pyodbc

# [database.]schema.name; the database part allows copies across databases on the same instance
NAME_RE = re.compile(r"^(?:([A-Za-z0-9_]+)\.)?([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)$")
TEMP_RE = re.compile(r"^#[A-Za-z0-9_]+$")
GO_RE = re.compile(r"^[ \t]*GO[ \t]*\r?$", re.IGNORECASE | re.MULTILINE)
TARGET_MODES = ("drop", "truncate")
# Leaves room for the _new suffix within SQL Server's 128-character limit
MAX_TARGET_NAME = 124


class ConfigError(Exception):
    pass


class NameRef(TypedDict):
    """A validated SOURCE/TARGET name, pre-rendered for each place it is used."""
    sql: str  # quoted name for statements: [db].[schema].[name], [schema].[name] or #temp
    lookup: str  # argument for OBJECT_ID()
    catalog: str  # sys.columns of the object's database
    prefix: str  # "[db]." or ""
    database: str  # database name, WH_DB when not given
    schema: Optional[str]  # None for #temp
    name: str


class Config(TypedDict):
    source: NameRef
    target: NameRef
    pre_sql: str
    pre_sql_transaction: bool
    target_mode: str
    columnstore: bool
    timeout: int


def log(message: str) -> None:
    print(message, flush=True)


def parse_bool(env: Mapping[str, str], var: str, default: bool) -> bool:
    value = env.get(var, "").strip().lower()
    if value == "":
        return default
    if value in ("true", "1", "yes"):
        return True
    if value in ("false", "0", "no"):
        return False
    raise ConfigError(f"{var} must be true or false")


def parse_name(env: Mapping[str, str], var: str, allow_temp: bool = False) -> NameRef:
    value = env.get(var, "").strip()
    if allow_temp and TEMP_RE.match(value):
        return NameRef(sql=value, lookup=f"tempdb..{value}", catalog="tempdb.sys.columns",
                       prefix="", database="tempdb", schema=None, name=value)
    match = NAME_RE.match(value)
    if not match:
        allowed = "[database.]schema.name or #temp" if allow_temp else "[database.]schema.name"
        raise ConfigError(f"{var} must be {allowed} (letters, digits, underscores)")
    database, schema, name = match.groups()
    prefix = f"[{database}]." if database else ""
    sql = f"{prefix}[{schema}].[{name}]"
    return NameRef(sql=sql, lookup=sql, catalog=f"{prefix}sys.columns",
                   prefix=prefix, database=database or env["WH_DB"], schema=schema, name=name)


def parse_config(env: Mapping[str, str]) -> Config:
    missing = [v for v in ("WH_HOST", "WH_DB", "WH_USER", "WH_PASS", "SOURCE", "TARGET") if not env.get(v)]
    if missing:
        raise ConfigError(f"missing required variables: {', '.join(missing)}")

    source = parse_name(env, "SOURCE", allow_temp=True)
    target = parse_name(env, "TARGET")
    if len(target["name"]) > MAX_TARGET_NAME:
        raise ConfigError(f"TARGET table name must be at most {MAX_TARGET_NAME} characters")

    # Compare with the connection's database filled in, so Reporting.X and DataWarehouse.Reporting.X match
    def identity(ref: NameRef) -> tuple:
        return ref["database"].lower(), str(ref["schema"]).lower(), ref["name"].lower()

    if identity(source) == identity(target):
        raise ConfigError("SOURCE and TARGET must be different objects")

    target_mode = env.get("TARGET_MODE", "drop").strip().lower() or "drop"
    if target_mode not in TARGET_MODES:
        raise ConfigError("TARGET_MODE must be drop or truncate")

    timeout = env.get("QUERY_TIMEOUT", "0").strip() or "0"
    if not timeout.isdigit():
        raise ConfigError("QUERY_TIMEOUT must be a whole number of seconds")

    return Config(
        source=source,
        target=target,
        pre_sql=env.get("PRE_SQL", ""),
        pre_sql_transaction=parse_bool(env, "PRE_SQL_TRANSACTION", True),
        target_mode=target_mode,
        columnstore=parse_bool(env, "COLUMNSTORE", True),
        timeout=int(timeout),
    )


def odbc_value(value: str) -> str:
    # Braces let values hold ; and = ; a closing brace is escaped by doubling it
    return "{" + value.replace("}", "}}") + "}"


def connection_string(env: Mapping[str, str]) -> str:
    return (
        "DRIVER={ODBC Driver 17 for SQL Server};"
        f"SERVER={odbc_value(env['WH_HOST'])};"
        f"DATABASE={odbc_value(env['WH_DB'])};"
        f"UID={odbc_value(env['WH_USER'])};"
        f"PWD={odbc_value(env['WH_PASS'])}"
    )


def redact(message: str, env: Mapping[str, str]) -> str:
    for var in ("WH_PASS", "WH_HOST", "WH_USER", "WH_DB"):
        value = env.get(var)
        if value:
            message = message.replace(value, "***")
    return message


def quote(column: str) -> str:
    return "[" + column.replace("]", "]]") + "]"


def split_batches(sql: str) -> list[str]:
    return [batch for batch in GO_RE.split(sql) if batch.strip()]


def run_step(cursor: pyodbc.Cursor, label: str, sql: str, *params: str) -> None:
    start = time.monotonic()
    cursor.execute(sql, *params)
    rowcount = cursor.rowcount
    # Drain every result set so errors raised by later statements surface here
    while cursor.nextset():
        pass
    log(f"{label}: {rowcount if rowcount is not None and rowcount >= 0 else '-'} rows, {time.monotonic() - start:.1f}s")


def object_exists(cursor: pyodbc.Cursor, lookup: str, object_type: Optional[str] = None) -> bool:
    if object_type:
        cursor.execute("SELECT OBJECT_ID(?, ?)", lookup, object_type)
    else:
        cursor.execute("SELECT OBJECT_ID(?)", lookup)
    row = cursor.fetchone()
    return row is not None and row[0] is not None


def columns(cursor: pyodbc.Cursor, ref: NameRef) -> list[tuple[str, bool]]:
    cursor.execute(
        f"SELECT name, is_identity FROM {ref['catalog']} WHERE object_id = OBJECT_ID(?) ORDER BY column_id",
        ref["lookup"],
    )
    return [(row[0], bool(row[1])) for row in cursor.fetchall()]


def insert_sql(target_sql: str, target_columns: list[tuple[str, bool]], source_sql: str) -> str:
    # Named column lists on both sides, so column order never shifts data
    names = ", ".join(quote(name) for name, _ in target_columns)
    sql = f"INSERT INTO {target_sql} WITH (TABLOCK) ({names}) SELECT {names} FROM {source_sql};"
    if any(identity for _, identity in target_columns):
        sql = f"SET IDENTITY_INSERT {target_sql} ON; {sql} SET IDENTITY_INSERT {target_sql} OFF;"
    return sql


def run_pre_sql(conn: pyodbc.Connection, cursor: pyodbc.Cursor, config: Config) -> None:
    batches = split_batches(config["pre_sql"])
    log(f"PRE_SQL: {len(batches)} batch(es), {'one transaction' if config['pre_sql_transaction'] else 'commit per batch'}")
    for number, batch in enumerate(batches, start=1):
        digest = hashlib.sha256(batch.encode("utf-8")).hexdigest()[:8]
        run_step(cursor, f"PRE_SQL batch {number} ({digest})", batch)
        if not config["pre_sql_transaction"]:
            conn.commit()
    conn.commit()


def load_drop(conn: pyodbc.Connection, cursor: pyodbc.Cursor, config: Config) -> None:
    source_sql = config["source"]["sql"]
    target = config["target"]
    new_name = f"{target['name']}_new"
    new_local = f"[{target['schema']}].[{new_name}]"
    new_sql = f"{target['prefix']}{new_local}"
    new_ref = NameRef(sql=new_sql, lookup=new_sql, catalog=target["catalog"], prefix=target["prefix"],
                      database=target["database"], schema=target["schema"], name=new_name)

    run_step(cursor, "drop leftover _new", f"DROP TABLE IF EXISTS {new_sql};")
    conn.commit()
    if config["columnstore"]:
        run_step(cursor, "create _new (shape only)", f"SELECT * INTO {new_sql} FROM {source_sql} WHERE 1 = 0;")
        conn.commit()
        run_step(cursor, "create clustered columnstore index",
                 f"CREATE CLUSTERED COLUMNSTORE INDEX {quote('CCI_' + target['name'])} ON {new_sql};")
        conn.commit()
        run_step(cursor, "load _new", insert_sql(new_sql, columns(cursor, new_ref), source_sql))
        conn.commit()
    else:
        run_step(cursor, "load _new", f"SELECT * INTO {new_sql} FROM {source_sql};")
        conn.commit()

    # Swap in one transaction: readers see the old table until the commit
    run_step(cursor, "drop old target", f"DROP TABLE IF EXISTS {target['sql']};")
    # sp_rename works only in the current database, so call the target database's copy with a two-part name
    run_step(cursor, "rename _new to target", f"EXEC {target['prefix']}sys.sp_rename ?, ?;", new_local, target["name"])
    conn.commit()


def load_truncate(conn: pyodbc.Connection, cursor: pyodbc.Cursor, config: Config) -> None:
    source = config["source"]
    target = config["target"]
    if config["columnstore"]:
        log("TARGET_MODE=truncate on an existing table: COLUMNSTORE ignored, existing indexes kept")

    target_columns = columns(cursor, target)
    source_names = {name.lower() for name, _ in columns(cursor, source)}
    target_names = {name.lower() for name, _ in target_columns}
    if source_names != target_names:
        missing = sorted(source_names - target_names)
        extra = sorted(target_names - source_names)
        raise ConfigError(
            "SOURCE and TARGET columns differ; "
            f"in SOURCE only: {', '.join(missing) or 'none'}; in TARGET only: {', '.join(extra) or 'none'}"
        )

    # TRUNCATE is transactional: a failed load rolls back to the old rows
    run_step(cursor, "truncate target", f"TRUNCATE TABLE {target['sql']};")
    run_step(cursor, "load target", insert_sql(target["sql"], target_columns, source["sql"]))
    conn.commit()


def main(env: Mapping[str, str]) -> int:
    try:
        config = parse_config(env)
    except ConfigError as error:
        log(f"Configuration error: {error}")
        return 1

    conn = None
    try:
        conn = pyodbc.connect(connection_string(env), autocommit=False)
        conn.timeout = config["timeout"]
        cursor = conn.cursor()

        if config["pre_sql"].strip():
            run_pre_sql(conn, cursor, config)

        if not object_exists(cursor, config["source"]["lookup"]):
            raise ConfigError("SOURCE object not found")

        target_exists = object_exists(cursor, config["target"]["lookup"], "U")
        if config["target_mode"] == "truncate" and target_exists:
            log("TARGET_MODE=truncate: reloading existing table in place")
            load_truncate(conn, cursor, config)
        else:
            if config["target_mode"] == "truncate":
                log("TARGET_MODE=truncate: target missing, creating it")
            load_drop(conn, cursor, config)

        cursor.execute(f"SELECT COUNT_BIG(*) FROM {config['target']['sql']};")
        row = cursor.fetchone()
        log(f"Done: target holds {row[0] if row else '?'} rows")
        return 0
    except Exception as error:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        log(f"Failed: {type(error).__name__}: {redact(str(error), env)}")
        return 1
    finally:
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    sys.exit(main(os.environ))
