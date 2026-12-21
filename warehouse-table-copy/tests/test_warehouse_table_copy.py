"""Tests for warehouse_table_copy.py. pyodbc is replaced by FakeDb (conftest.py); nothing connects."""
import pytest

from warehouse_table_copy import main, split_batches


# --- configuration -----------------------------------------------------------

@pytest.mark.parametrize("value", ["HR.x;DROP TABLE y", "x", "a.b.c.d", "Db..x", ".HR.x", "HR.[x]", "HR.x y", "Db;x.HR.y"])
def test_rejects_unsafe_identifiers(db, env, capsys, value):
    # Guards against SQL injection through SOURCE/TARGET names
    env["TARGET"] = value
    assert main(env) == 1
    assert db.connect_calls == 0
    assert "TARGET must be" in capsys.readouterr().out


def test_rejects_same_source_and_target(db, env):
    env["TARGET"] = "reporting.sample_v"
    assert main(env) == 1
    assert db.connect_calls == 0


def test_rejects_same_object_with_and_without_database(db, env):
    # WH_DB is FakeDb, so FakeDb.Reporting.Sample_V is the SOURCE itself
    env["TARGET"] = "fakedb.Reporting.Sample_V"
    assert main(env) == 1
    assert db.connect_calls == 0


def test_same_name_in_other_database_allowed(db, env):
    env["TARGET"] = "OtherDb.Reporting.Sample_V"
    db.columns["[OtherDb].[Reporting].[Sample_V_new]"] = [("PayDate", False), ("Amount", False)]
    assert main(env) == 0


def test_cross_database_drop(db, env):
    # Copies across databases on one instance: three-part names everywhere except sp_rename,
    # which only works in its own database and takes a two-part name
    env["SOURCE"] = "SrcDb.Reporting.Sample_V"
    env["TARGET"] = "HrDb.HR.Sample_C"
    db.objects["[SrcDb].[Reporting].[Sample_V]"] = True
    db.columns["[HrDb].[HR].[Sample_C_new]"] = [("PayDate", False), ("Amount", False)]
    assert main(env) == 0
    assert ("execute", "SELECT OBJECT_ID(?)", ("[SrcDb].[Reporting].[Sample_V]",)) in db.events
    assert ("execute", "SELECT OBJECT_ID(?, ?)", ("[HrDb].[HR].[Sample_C]", "U")) in db.events
    assert db.ran("DROP TABLE IF EXISTS [HrDb].[HR].[Sample_C_new];")
    assert db.ran("SELECT * INTO [HrDb].[HR].[Sample_C_new] FROM [SrcDb].[Reporting].[Sample_V] WHERE 1 = 0")
    assert db.ran("CREATE CLUSTERED COLUMNSTORE INDEX [CCI_Sample_C] ON [HrDb].[HR].[Sample_C_new]")
    assert db.ran("FROM [HrDb].sys.columns")
    assert db.ran("INSERT INTO [HrDb].[HR].[Sample_C_new] WITH (TABLOCK) ([PayDate], [Amount]) "
                  "SELECT [PayDate], [Amount] FROM [SrcDb].[Reporting].[Sample_V];")
    assert db.ran("DROP TABLE IF EXISTS [HrDb].[HR].[Sample_C];")
    rename = db.index("sp_rename")
    assert db.events[rename][1] == "EXEC [HrDb].sys.sp_rename ?, ?;"
    assert db.events[rename][2] == ("[HR].[Sample_C_new]", "Sample_C")
    assert db.ran("SELECT COUNT_BIG(*) FROM [HrDb].[HR].[Sample_C];")


def test_cross_database_truncate(db, env):
    # Column checks must read each database's own catalog, not the connection's
    env["SOURCE"] = "SrcDb.Reporting.Sample_V"
    env["TARGET"] = "HrDb.HR.Sample_C"
    env["TARGET_MODE"] = "truncate"
    db.objects["[SrcDb].[Reporting].[Sample_V]"] = True
    db.objects["[HrDb].[HR].[Sample_C]"] = True
    db.columns["[SrcDb].[Reporting].[Sample_V]"] = [("PayDate", False), ("Amount", False)]
    db.columns["[HrDb].[HR].[Sample_C]"] = [("PayDate", False), ("Amount", False)]
    assert main(env) == 0
    assert ("execute", "SELECT name, is_identity FROM [HrDb].sys.columns WHERE object_id = OBJECT_ID(?) "
            "ORDER BY column_id", ("[HrDb].[HR].[Sample_C]",)) in db.events
    assert ("execute", "SELECT name, is_identity FROM [SrcDb].sys.columns WHERE object_id = OBJECT_ID(?) "
            "ORDER BY column_id", ("[SrcDb].[Reporting].[Sample_V]",)) in db.events
    assert db.ran("TRUNCATE TABLE [HrDb].[HR].[Sample_C];")
    assert db.ran("INSERT INTO [HrDb].[HR].[Sample_C] WITH (TABLOCK)")


def test_allows_temp_source(db, env):
    # A #temp built by PRE_SQL lives in this session and is looked up through tempdb
    env["SOURCE"] = "#stage"
    env["PRE_SQL"] = "SELECT 1 AS PayDate, 2 AS Amount INTO #stage;"
    db.objects["tempdb..#stage"] = True
    assert main(env) == 0
    assert ("execute", "SELECT OBJECT_ID(?)", ("tempdb..#stage",)) in db.events
    assert db.ran("SELECT * INTO [HR].[Sample_C_new] FROM #stage WHERE 1 = 0")


def test_missing_source_fails_before_load(db, env):
    db.objects.clear()
    assert main(env) == 1
    assert not db.ran("INTO [HR]")


# --- PRE_SQL -------------------------------------------------------------------

def test_pre_sql_split_on_go():
    sql = "SELECT 1\nGO\nselect 2\n  go  \r\nSELECT 'GO'\nSELECT 1 AS GOAL\nGO\n"
    batches = split_batches(sql)
    assert len(batches) == 3
    assert "SELECT 'GO'" in batches[2] and "GOAL" in batches[2]


def test_pre_sql_failure_rolls_back_and_skips_copy(db, env):
    env["PRE_SQL"] = "UPDATE a SET b = 1\nGO\nUPDATE broken SET c = 2"
    db.fail_on["broken"] = "Invalid object name"
    assert main(env) == 1
    assert ("rollback",) in db.events
    assert ("commit",) not in db.events
    assert not db.ran("INTO [HR]")


def test_pre_sql_single_transaction_commits_once(db, env):
    env["PRE_SQL"] = "UPDATE a SET b = 1\nGO\nUPDATE a SET b = 2"
    assert main(env) == 0
    first, second = db.index("SET b = 1"), db.index("SET b = 2")
    assert ("commit",) not in db.events[first:second]


def test_pre_sql_commit_per_batch(db, env):
    env["PRE_SQL"] = "UPDATE a SET b = 1\nGO\nUPDATE a SET b = 2"
    env["PRE_SQL_TRANSACTION"] = "false"
    assert main(env) == 0
    first, second = db.index("SET b = 1"), db.index("SET b = 2")
    assert ("commit",) in db.events[first:second]


def test_pre_sql_drains_result_sets(db, env):
    # Without draining, errors from later statements in a batch are silently lost
    env["PRE_SQL"] = "UPDATE a SET b = 1; UPDATE a SET b = 2; UPDATE a SET b = 3"
    db.extra_sets = 2
    assert main(env) == 0
    start = db.index("SET b = 1")
    following = db.events[start + 1:start + 4]
    assert following == [("nextset",)] * 3


# --- drop mode (default) -------------------------------------------------------

def test_target_mode_defaults_to_drop(db, env):
    db.objects["[HR].[Sample_C]"] = True
    assert main(env) == 0
    assert db.ran("[HR].[Sample_C_new]")
    assert db.ran("sp_rename")
    assert not db.ran("TRUNCATE")


def test_target_mode_invalid_rejected(db, env):
    env["TARGET_MODE"] = "delete"
    assert main(env) == 1
    assert db.connect_calls == 0


def test_columnstore_order(db, env):
    # The CCI must exist before the load so rows go straight into compressed rowgroups
    assert main(env) == 0
    shape = db.index("SELECT * INTO [HR].[Sample_C_new] FROM [Reporting].[Sample_V] WHERE 1 = 0")
    cci = db.index("CREATE CLUSTERED COLUMNSTORE INDEX [CCI_Sample_C] ON [HR].[Sample_C_new]")
    load = db.index("INSERT INTO [HR].[Sample_C_new] WITH (TABLOCK) ([PayDate], [Amount])")
    assert shape < cci < load


def test_columnstore_off_uses_single_select_into(db, env):
    env["COLUMNSTORE"] = "false"
    assert main(env) == 0
    assert db.ran("SELECT * INTO [HR].[Sample_C_new] FROM [Reporting].[Sample_V];")
    assert not db.ran("COLUMNSTORE")
    assert not db.ran("INSERT INTO")


def test_swap_in_one_transaction(db, env):
    assert main(env) == 0
    drop = db.index("DROP TABLE IF EXISTS [HR].[Sample_C];")
    rename = db.index("sp_rename")
    assert ("commit",) not in db.events[drop:rename]
    assert db.events[rename][2] == ("[HR].[Sample_C_new]", "Sample_C")


def test_swap_failure_rolls_back(db, env):
    # The DROP of the old table must roll back so readers keep the old copy
    db.fail_on["sp_rename"] = "rename failed"
    assert main(env) == 1
    drop = db.index("DROP TABLE IF EXISTS [HR].[Sample_C];")
    assert ("commit",) not in db.events[drop:]
    assert ("rollback",) in db.events[drop:]


def test_identity_column_uses_identity_insert(db, env):
    # SELECT INTO copies IDENTITY; inserting explicit values needs IDENTITY_INSERT
    db.columns["[HR].[Sample_C_new]"] = [("Id", True), ("Amount", False)]
    assert main(env) == 0
    load = next(sql for sql in db.sql if "INSERT INTO" in sql)
    assert load.startswith("SET IDENTITY_INSERT [HR].[Sample_C_new] ON;")
    assert load.endswith("SET IDENTITY_INSERT [HR].[Sample_C_new] OFF;")


# --- truncate mode -------------------------------------------------------------

def test_truncate_existing_target(db, env):
    env["TARGET_MODE"] = "truncate"
    db.objects["[HR].[Sample_C]"] = True
    assert main(env) == 0
    truncate = db.index("TRUNCATE TABLE [HR].[Sample_C];")
    load = db.index("INSERT INTO [HR].[Sample_C] WITH (TABLOCK)")
    assert ("commit",) not in db.events[truncate:load]
    assert not db.ran("_new")
    assert not db.ran("DROP TABLE")
    assert not db.ran("sp_rename")


def test_truncate_load_failure_rolls_back(db, env):
    env["TARGET_MODE"] = "truncate"
    db.objects["[HR].[Sample_C]"] = True
    db.fail_on["INSERT INTO"] = "load failed"
    assert main(env) == 1
    truncate = db.index("TRUNCATE TABLE")
    assert ("commit",) not in db.events[truncate:]
    assert ("rollback",) in db.events[truncate:]


def test_truncate_column_mismatch_fails(db, env, capsys):
    env["TARGET_MODE"] = "truncate"
    db.objects["[HR].[Sample_C]"] = True
    db.columns["[HR].[Sample_C]"] = [("PayDate", False), ("OldColumn", False)]
    assert main(env) == 1
    assert not db.ran("TRUNCATE")
    out = capsys.readouterr().out
    assert "amount" in out and "oldcolumn" in out


def test_truncate_column_order_uses_names(db, env):
    # INSERT ... SELECT * is positional; named lists keep reordered columns aligned
    env["TARGET_MODE"] = "truncate"
    db.objects["[HR].[Sample_C]"] = True
    db.columns["[HR].[Sample_C]"] = [("Amount", False), ("PayDate", False)]
    assert main(env) == 0
    assert db.ran(
        "INSERT INTO [HR].[Sample_C] WITH (TABLOCK) ([Amount], [PayDate]) "
        "SELECT [Amount], [PayDate] FROM [Reporting].[Sample_V];"
    )


def test_truncate_missing_target_bootstraps(db, env):
    env["TARGET_MODE"] = "truncate"
    assert main(env) == 0
    assert not db.ran("TRUNCATE")
    assert db.ran("CREATE CLUSTERED COLUMNSTORE INDEX")
    assert db.ran("sp_rename")


# --- logging -------------------------------------------------------------------

def test_logs_hide_secrets_and_sql(db, env, capsys):
    env["PRE_SQL"] = "UPDATE a SET marker_text_in_pre_sql = 1"
    assert main(env) == 0
    db.connect_error = RuntimeError(f"Login failed for {env['WH_USER']} on {env['WH_HOST']} with {env['WH_PASS']}")
    assert main(env) == 1
    out = capsys.readouterr().out
    for value in (env["WH_PASS"], env["WH_HOST"], env["WH_USER"], "marker_text_in_pre_sql"):
        assert value not in out