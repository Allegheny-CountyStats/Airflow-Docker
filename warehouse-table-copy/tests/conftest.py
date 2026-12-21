import sys
import types
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "Tags" / "1.0"))

try:
    import pyodbc  # noqa: F401
except ImportError:
    # Tests never connect; a stub module is enough when pyodbc isn't installed
    sys.modules["pyodbc"] = types.ModuleType("pyodbc")

import warehouse_table_copy  # noqa: E402

SOURCE = "Reporting.Sample_V"
TARGET = "HR.Sample_C"


class FakeCursor:
    def __init__(self, db):
        self.db = db
        self.rowcount = -1
        self._one = None
        self._all = []
        self._extra_sets = 0

    def execute(self, sql, *params):
        self.db.events.append(("execute", sql, params))
        for marker, message in self.db.fail_on.items():
            if marker in sql:
                raise RuntimeError(message)
        self.rowcount = 5
        self._extra_sets = self.db.extra_sets
        if sql.startswith("SELECT OBJECT_ID"):
            self._one = (1 if self.db.objects.get(params[0], False) else None,)
        elif "sys.columns" in sql:
            self._all = self.db.columns.get(params[0], [])
        elif "COUNT_BIG" in sql:
            self._one = (42,)

    def nextset(self):
        self.db.events.append(("nextset",))
        if self._extra_sets > 0:
            self._extra_sets -= 1
            return True
        return False

    def fetchone(self):
        return self._one

    def fetchall(self):
        return self._all


class FakeConnection:
    def __init__(self, db):
        self.db = db
        self.timeout = 0

    def cursor(self):
        return FakeCursor(self.db)

    def commit(self):
        self.db.events.append(("commit",))

    def rollback(self):
        self.db.events.append(("rollback",))

    def close(self):
        self.db.events.append(("close",))


class FakeDb:
    """Records every statement, commit and rollback the script issues."""

    def __init__(self):
        self.events = []
        self.objects = {"[Reporting].[Sample_V]": True}
        self.columns = {
            "[Reporting].[Sample_V]": [("PayDate", False), ("Amount", False)],
            "[HR].[Sample_C_new]": [("PayDate", False), ("Amount", False)],
            "[HR].[Sample_C]": [("PayDate", False), ("Amount", False)],
        }
        self.fail_on = {}
        self.extra_sets = 0
        self.connect_calls = 0
        self.connect_error = None

    def connect(self, conn_str, autocommit=True):
        self.connect_calls += 1
        if self.connect_error:
            raise self.connect_error
        assert autocommit is False
        return FakeConnection(self)

    @property
    def sql(self):
        return [event[1] for event in self.events if event[0] == "execute"]

    def index(self, marker):
        """Position in the event list of the first statement containing marker."""
        for position, event in enumerate(self.events):
            if event[0] == "execute" and marker in event[1]:
                return position
        raise AssertionError(f"no statement containing {marker!r}")

    def ran(self, marker):
        return any(marker in sql for sql in self.sql)


@pytest.fixture
def db(monkeypatch):
    fake = FakeDb()
    monkeypatch.setattr(warehouse_table_copy.pyodbc, "connect", fake.connect, raising=False)
    return fake


@pytest.fixture
def env():
    return {
        "WH_HOST": "fake-host.example",
        "WH_DB": "FakeDb",
        "WH_USER": "fake_user",
        "WH_PASS": "fake-pass-123",
        "SOURCE": SOURCE,
        "TARGET": TARGET,
    }