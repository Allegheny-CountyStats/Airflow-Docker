#!/usr/bin/env Rscript
require(DBI)
require(dplyr)

# dotenv::load_dot_env()

dept <- Sys.getenv("DEPT")
table <- Sys.getenv('TABLE')
tables <- Sys.getenv('TABLES', table)
tables <- unlist(strsplit(tables, ","))
if (length(tables) == 0) stop("No tables given: set TABLES (or TABLE)")
req_tables <- Sys.getenv('REQ_TABLES')
req_tables <- unlist(strsplit(req_tables, ","))

target_schema <- Sys.getenv('TARGET_SCHEMA', "Master")

id_cols <- Sys.getenv("ID_COLS")
id_cols <- unlist(strsplit(id_cols, ","))

source <- Sys.getenv('SOURCE')

wh_host <- Sys.getenv('WH_HOST')
wh_db <- Sys.getenv('WH_DB')
wh_user <- Sys.getenv('WH_USER')
wh_pass <- Sys.getenv('WH_PASS')

wh_con <- dbConnect(odbc::odbc(), driver = "{ODBC Driver 17 for SQL Server}", server = wh_host, database = wh_db, UID = wh_user, pwd = wh_pass)

# Run Once for each table
for (table in tables) {
  # Get Preload Table
  table_name <-  paste(dept, source, table, sep = "_")
  prel_table <- paste0("Staging.", table_name)
  new_table <- paste0(target_schema, ".", paste(dept, source, table, sep = "_"))

  join <- "ON"
  for (id_col in id_cols) {
    if (join == "ON") {
      join <- paste0(join ," m.", id_col," = s.", id_col)
    } else {
      join <- paste0(join ," AND m.", id_col," = s.", id_col)
    }
  }

  # Skip if No Table to Append with
  if(dbExistsTable(wh_con, Id(schema = target_schema, table = table_name))) {
    # Gather column names
    cols <- paste0("SELECT COLUMN_NAME
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME = '", table_name, "' AND TABLE_SCHEMA = 'Staging'")
    cn <- dbGetQuery(wh_con, cols)$COLUMN_NAME
    col_names <- paste0("[", cn, "]", collapse = ", ")

    # Delete and re-insert in one transaction, so a failed insert rolls the delete back
    dbWithTransaction(wh_con, {
      # Delete rows
      sql_insert <- paste0("
      DELETE m
      FROM ", new_table, " m
      INNER JOIN ", prel_table, " s ", join, ";")
      x <- dbExecute(wh_con, sql_insert)
      print(paste0(x, " rows matched with ", prel_table," and then deleted from ", new_table))

      # Append to Master Table
      sql_insert <- paste0(
        "WITH NewData AS (SELECT ", col_names, " FROM ", prel_table, ")
         INSERT INTO ", new_table, " (", col_names, ")
         SELECT ", col_names, " FROM NewData;"
      )
      y <- dbExecute(wh_con, sql_insert)
    })

    if(y-x < 0){
      print(paste("Difference of", x-y, "rows deleted within master without replacement/update from staging"))
    }else{
      print(paste(y, "records added back to", new_table))
    }

    # Drop Staging Table
    sql_drop <- paste('DROP TABLE IF EXISTS', prel_table)
    dbExecute(wh_con, sql_drop)
  } else {
    sql_move <- paste("ALTER SCHEMA", target_schema, "TRANSFER", prel_table)
    dbExecute(wh_con, sql_move)
  }
}

# Disconnect from Warehouse
dbDisconnect(wh_con)