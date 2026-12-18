# LOTGenerator

**An R and SQL workflow for deriving oncology lines of therapy from longitudinal treatment records.**

A line of therapy is a course of treatment identified using a study's rules about regimens, switches, and interruptions. In observational research, the same treatment history can produce different line assignments under different definitions. Those assignments can change who enters a second-line cohort and the denominators used to describe treatment patterns.

## Try it in R in five minutes

Open [the synthetic example](examples/line-of-therapy.R) in RStudio and run it, or run this command from a copy of the repository:

```sh
Rscript examples/line-of-therapy.R
```

The example uses five fictional treatment records and runs in base R. It starts a new line when a patient's regimen changes or when the gap since their previous treatment exceeds a specified threshold.

| Allowed gap | P01 last line | P02 last line | Patients reaching line two |
| ---: | ---: | ---: | ---: |
| 42 days | 2 | 2 | 2 of 2 |
| 60 days | 2 | 1 | 1 of 2 |

**Try this in class.** Before running the code, predict which patient's line changes when the threshold goes from 42 to 60 days. Then explain how this changes the cohort and name one reason a gap in records might occur even if a patient continued treatment.

The example isolates a single definition so students can trace it by hand. The warehouse workflow below also maps source records, creates treatment episodes, builds combination regimens, and applies setting and line adjustments.

## Warehouse workflow

| Stage | What it does |
| --- | --- |
| Source mapping | Uses workbook rules to map source codes and descriptions to treatment records. |
| Episodes | Groups treatment records into episodes using the configured timing rules. |
| Regimens | Combines treatment episodes into regimens. |
| Lines and setting | Derives line numbers and settings, with optional workbook-driven adjustments. |

The repository installs as the R package `LOTAutomater` and exports the `LOTGenerator` R6 class. With package dependencies installed, run `R CMD INSTALL .` from the repository root. See [the warehouse walkthrough](Implementation.rmd) for the R calls and workbook tabs.

The warehouse workflow requires a compatible database, mapped source tables, and a writable scratch schema. It creates and replaces intermediate and output tables. Review cohort rules and check derived lines against known patient timelines before relying on the output for a study.
