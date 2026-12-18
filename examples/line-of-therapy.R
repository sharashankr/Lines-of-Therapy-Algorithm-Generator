# All identifiers, treatments, and dates below are synthetic.
treatment <- data.frame(
  patient = c("P01", "P01", "P01", "P02", "P02"),
  day = as.Date("2026-01-01") + c(0, 21, 42, 0, 56),
  regimen = c("Regimen A", "Regimen A", "Regimen B", "Regimen A", "Regimen A")
)

# This classroom rule starts a new line after a regimen change or a gap
# exceeding the specified number of days. The warehouse algorithm uses
# more detailed study-specific rules.
assign_example_lines <- function(events, gap_days) {
  events <- events[order(events$patient, events$day), ]
  previous_patient <- c(NA_character_, head(events$patient, -1))
  previous_regimen <- c(NA_character_, head(events$regimen, -1))
  previous_day <- c(as.Date(NA), head(events$day, -1))

  events$new_line <- is.na(previous_patient) |
    events$patient != previous_patient |
    events$regimen != previous_regimen |
    as.integer(events$day - previous_day) > gap_days
  events$line <- as.integer(ave(events$new_line, events$patient, FUN = cumsum))
  events
}

lines_42 <- assign_example_lines(treatment, gap_days = 42)
lines_60 <- assign_example_lines(treatment, gap_days = 60)
print(lines_42, row.names = FALSE)

# Count patients who reach line two under each definition.
patient_fraction <- function(lines) {
  mean(tapply(lines$line >= 2L, lines$patient, any))
}
summary <- data.frame(
  gap_days = c(42L, 60L),
  fraction_reaching_line_two = c(patient_fraction(lines_42), patient_fraction(lines_60))
)
print(summary, row.names = FALSE)

stopifnot(
  identical(lines_42$line, c(1L, 1L, 2L, 1L, 2L)),
  identical(lines_60$line, c(1L, 1L, 2L, 1L, 1L))
)
