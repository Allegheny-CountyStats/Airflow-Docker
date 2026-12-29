#  staging-to-warehouse

Provide a list of tables within a Staging schema and move them to the Master Datawarehouse schema. All enviornmental variables in the example are required.

Image name: `countystats/staging-to-warehouse:r`

* Overwrite command: `Rscript staging_to_warehouse.R'`
  * In the `2.0` tag, all three scripts accept `TABLE` for a single table (or `TABLES`) and stop with an error if no tables are given
* Append Command: `Rscript staging_append_warehouse.R`
  * Can specify which tables must produce new rows with 'REQ_TABLES' variable
* Replace/Append Command: `Rscript staging_replace_warehouse.R`
  * Can specify which tables must produce new rows with 'REQ_TABLES' variable
  * Deletes the Master rows that match Staging on `ID_COLS` (plural, comma separated), then inserts every Staging row. The `r` tag ignores `ID_COLS`.
  * In the `2.1` tag, the delete and insert run in one transaction, so a failed insert rolls the delete back. It also prints a message when fewer rows are inserted than deleted.

Tags:
- r
- health
- calc_col
- 2.0
- 2.1


## Tests

Offline tests for the `2.0` and `2.1` scripts live in `tests/`. They mock DBI, so no warehouse connection is needed (requires `testthat`, `withr`, `DBI`, `odbc`, `dplyr`). From this folder:

```
Rscript -e 'testthat::test_dir("tests")'
```

## Example Dag Usages:

#### Overwrite Example:
```
connection = BaseHook.get_connection("mssql_connection_id")
wh_connection = BaseHook.get_connection("data_warehouse")
...
staging_to_warehouse = DockerOperator(
                task_id='staging_to_warehouse',
                image='countystats/staging-to-warehouse:r',
                api_version=Variable.get("docker_api_version"),
                auto_remove='force',
                environment={
                    'DEPT': 'Department_Name',
                    'TABLES': 'Name,Of,Tables,Comma,Separated',
                    'REQ_TABLES': 'Tables, Names, Comma,Separated', # New rows required, must exist in TABLES variable
                    'ID_COL': 'id_col', #ID_COLS must have the same name if doing multiple tables
                    'SOURCE': connection.schema,
                    'WH_HOST': wh_connection.host,
                    'WH_DB': wh_connection.schema,
                    'WH_USER': wh_connection.login,
                    'WH_PASS': wh_connection.password
                },
                docker_url='unix://var/run/docker.sock',
                command='Rscript staging_to_warehouse.R',
                network_mode="bridge"
        )
```

#### Replace/Append Example:
```
connection = BaseHook.get_connection("mssql_connection_id")
wh_connection = BaseHook.get_connection("data_warehouse")
...
staging_to_warehouse = DockerOperator(
                task_id='staging_to_warehouse',
                image='countystats/staging-to-warehouse:r',
                api_version=Variable.get("docker_api_version"),
                auto_remove='force',
                environment={
                    'DEPT': 'Department_Name_and/or_Warehouse_Schema',
                    'TABLE': 'TableName' OR 'TABLES': 'Comma,Separated,Table,Names',
                    'REQ_TABLES': 'Tables, Names, Comma,Separated', # New rows required, must exist in TABLES variable
                    'ID_COLS': 'id_col', #Comma separated; ID_COLS must have the same name if doing multiple tables
                    'CALC_UID': 'NO', #Indicates whether ID_COLS is a calculated field: if so, excldues from insert statement, available in 'staging-to-warehouse:calc_col'
                    'SOURCE': connection.schema,
                    'WH_HOST': wh_connection.host,
                    'WH_DB': wh_connection.schema,
                    'WH_USER': wh_connection.login,
                    'WH_PASS': wh_connection.password
                },
                docker_url='unix://var/run/docker.sock',
                command='Rscript staging_replace_warehouse.R',
                network_mode="bridge"
        )
```
