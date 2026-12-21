# Warehouse Table Copy
Copies a view or table into a table on the **same** SQL Server database. All the work runs inside SQL Server (`SELECT INTO` / `INSERT ... SELECT`), so no rows pass through the container, which makes it fast for large views (tens of millions of rows). Optional `PRE_SQL` runs first on the same session for transformations or staging.

Use it instead of `inter-warehouse-transfer` when the source and target are in the same database. For copies between different servers, keep using `inter-warehouse-transfer`.

Image Name: `countystats/warehouse-table-copy:1.0`

## Environment Variables
* WH_HOST, WH_DB, WH_USER, WH_PASS: Warehouse connection values*
* SOURCE: `[database.]schema.name` of the view or table to copy, or `#temp` created by `PRE_SQL`*
* TARGET: `[database.]schema.name` of the table to create or replace*
  * Without the database part, names refer to WH_DB. With it, SOURCE and TARGET can be in different databases on the **same** instance; the copy still runs on the server.
* PRE_SQL: SQL run before the copy. Separate batches with a line holding only `GO`
* PRE_SQL_TRANSACTION: `true` runs all PRE_SQL batches in one transaction that rolls back on error; `false` commits after each batch
  * Default: true
* TARGET_MODE: what to do with an existing TARGET
  * `drop` (default): load into `<TARGET>_new`, then drop TARGET and rename `_new` in one transaction. Readers see the old copy until the swap.
  * `truncate`: `TRUNCATE` and reload TARGET in one transaction. This keeps the existing indexes, table-level grants and dependent objects, but the table is locked for the whole load. If TARGET doesn't exist yet, it's created as in `drop`. SOURCE and TARGET must have the same column names (the order can differ).
* COLUMNSTORE: `true` builds a new TARGET as a clustered columnstore index: an empty table, then the index, then a parallel `INSERT ... WITH (TABLOCK)` straight into compressed rowgroups. `false` uses a single `SELECT * INTO`. Ignored when `truncate` reloads an existing table.
  * Default: true
* QUERY_TIMEOUT: statement timeout in seconds; 0 means none
  * Default: 0

(*) Required variable

SOURCE and TARGET accept only letters, digits and underscores in each part, and the script quotes them as `[database].[schema].[name]`.

## Copying across databases
* Use three-part names, for example `'SOURCE': 'DataWarehouse.Reporting.Sample_V'` and `'TARGET': 'OtherDb.HR.Sample_C'`. The WH_* connection can point at either database.
* Both databases must be on the same SQL Server instance. Use `inter-warehouse-transfer` for copies between servers.
* The login needs a user in both databases: `SELECT` on SOURCE, and `CREATE TABLE` plus `ALTER` on the TARGET schema.
* Minimal logging depends on the TARGET database's recovery model.
* A `#temp` SOURCE always lives in `tempdb` and works with a TARGET in any database.

The log shows step names, row counts and durations. It never shows row data, connection values or the PRE_SQL text (each batch is identified by a short hash). The script exits 1 on any failure.

## Run-time values in PRE_SQL
The script runs PRE_SQL exactly as it receives it, with no placeholder substitution. There are two ways to make it change from run to run:

* **Airflow Jinja (values that depend on the run):** DockerOperator renders `environment` with Jinja when the task starts. Template values in PRE_SQL, including SQL loaded with `read_sql()`, are filled in for each run and follow its logical date, so backfills and reruns get the right values:
  ```
  'PRE_SQL': """
  SELECT * INTO #stage
  FROM Reporting.Sample_V
  WHERE PayDate >= '{{ data_interval_start | ds }}'
    AND FiscalYear = {{ logical_date.year }};
  """,
  'SOURCE': '#stage',
  ```
* **T-SQL variables (values the server can work out):** `DECLARE @fy int = YEAR(DATEADD(month, 6, GETDATE()));`. For object names that change, use dynamic SQL with `QUOTENAME()` and `sp_executesql`.

Things to watch:
* Write inline PRE_SQL in the DAG as a triple-quoted string (`"""..."""`), as in the example above, so T-SQL `"quoted identifiers"` and `'string literals'` need no escaping. SQL loaded with `read_sql()` needs nothing extra.
* Any `{{ }}`, `{% %}` or `{# #}` in PRE_SQL is rendered as Jinja. SQL that needs those characters literally must escape them, for example `{{ '{{' }}`, or wrap the block in `{% raw %}...{% endraw %}`.
* Avoid Python `.format()` on PRE_SQL in the DAG. It runs when the scheduler parses the DAG file, not when the task runs, so `datetime.now()` gives the parse time and is wrong for backfills. It also requires doubling every `{` and `}` in the SQL, which clashes with Jinja.
* Jinja inserts values as plain text. Use only Airflow-provided values (dates, params set in DAG code), never free-text user input.

## Notes
* PRE_SQL runs with the Airflow login's rights. Set it only from DAG code.
* Identity columns are loaded with `SET IDENTITY_INSERT`. `rowversion`/`timestamp` columns in SOURCE aren't supported.
* `truncate` fails if TARGET is referenced by a foreign key or a schema-bound view.

## DBA prerequisites
* SQL Server 2016+ (compat level 130+) for the parallel `TABLOCK` insert into a columnstore index. 2017+ if a column is `varchar(max)`/`nvarchar(max)` and COLUMNSTORE is on.
* The login needs `CREATE TABLE`, `ALTER` on the TARGET schema, `SELECT` on SOURCE, and whatever PRE_SQL touches.
* `drop` mode loses table-level grants on TARGET at each swap. Grant readers access on the schema, or use `truncate`.

## Dag Example
```
wh_connection = BaseHook.get_connection("data_warehouse")
...
transfer_HR_PaymentHistory = DockerOperator(
        task_id='transfer_HR_PaymentHistory',
        image='countystats/warehouse-table-copy:1.0',
        api_version=Variable.get("docker_api_version"),
        auto_remove='force',
        execution_timeout=timedelta(minutes=60),
        environment={
            'SOURCE': 'Reporting.HumanResources_JDE_EmployeePaymentHistory_V',
            'TARGET': 'HR.HumanResources_JDE_EmployeePaymentHistory_V_C',
            'WH_HOST': wh_connection.host,
            'WH_DB': wh_connection.schema,
            'WH_USER': wh_connection.login,
            'WH_PASS': wh_connection.password
        },
        docker_url='unix://var/run/docker.sock',
        network_mode="bridge"
    )
```
For a transformation before the copy, add `'PRE_SQL': read_sql('my_transform.sql')`. A `#temp` table built there can be the SOURCE.

## Tests
Offline (pyodbc is replaced by a fake connection). From this folder:
```
pip install -r requirements-test.txt
python -m pytest
```
`tests/test_warehouse_table_copy.py` covers the identifier checks, copies across databases, PRE_SQL batching, transactions and rollback, columnstore load order, the drop swap, truncate mode, identity columns, and keeping secrets and PRE_SQL text out of the log.