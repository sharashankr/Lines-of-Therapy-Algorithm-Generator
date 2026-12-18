\name{LOTGenerator}
\alias{LOTGenerator}
\title{Derive lines of therapy in a data warehouse}
\description{Constructs an R6 workflow that builds episodes, regimens, lines
of therapy, and treatment settings using SQL and a study configuration workbook.}
\usage{LOTGenerator}
\details{
Create an instance with
\code{LOTGenerator$new(conn, schema, file_path, identifier)}.
Pass a DBI connection to the warehouse, a writable analysis schema, the
path to the study workbook, and a prefix for intermediate and output tables.
The workflow creates and replaces tables. Use a dedicated schema and a unique
prefix for each run. The workbook and source tables must match the study's
schema and operational definitions.
}
