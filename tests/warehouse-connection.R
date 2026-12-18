library(LOTAutomater)

# Record SQL dispatch without a live warehouse.
methods::setClass("RecordingConnection", contains = "DBIConnection",
                  slots = c(log = "environment"))
methods::setMethod(
  DBI::dbGetQuery,
  signature = c("RecordingConnection", "character"),
  definition = function(conn, statement, ...) {
    conn@log$queries <- c(conn@log$queries, statement)
    data.frame()
  }
)

log <- new.env(parent = emptyenv())
warehouse <- methods::new("RecordingConnection", log = log)
lot <- LOTGenerator$new(warehouse, "analysis_scratch", "unused.xlsx", "qa")
invisible(lot$regimens())
invisible(lot$lines())

stopifnot(
  any(grepl("CREATE TABLE analysis_scratch.qa_regimens", log$queries, fixed = TRUE)),
  any(grepl("CREATE TABLE analysis_scratch.qa_lines", log$queries, fixed = TRUE))
)
