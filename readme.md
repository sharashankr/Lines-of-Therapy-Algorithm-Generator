# LOTGenerator | Oncology real-world evidence in R

**An R and SQL toolkit for reconstructing patient treatment histories from longitudinal electronic medical records (EMR) and claims data.**

## Why lines of therapy matter

Health economics and outcomes research (HEOR) often requires understanding how patients are treated in routine care. A line of therapy (LOT) is a treatment course defined by a study's rules about the drugs used together, changes in treatment, and interruptions. For example, a patient may start on a first-line regimen, switch to a second-line regimen, and later receive a third line.

Claims and EMR data typically contain individual prescriptions, dispensings, administrations, or treatment dates. Researchers must reconstruct the regimens and their sequence before they can answer questions such as:

| Research question | How line-of-therapy data helps |
| --- | --- |
| Who receives second-line treatment, and which regimens are used? | Define the eligible cohort, treatment groups, and denominator for treatment-pattern estimates. |
| How long do patients remain on a regimen? | Identify start and end dates for measuring observed treatment duration. |
| How are patients treated in routine care compared with trial populations? | Describe treatment history and create clinically meaningful groups for real-world benchmarks. |
| Where might there be unmet needs or resource use after earlier treatments? | Define patient groups by treatment sequence for subsequent outcomes and cost analyses. |

LOTGenerator uses configurable treatment mappings and SQL to construct episodes, regimens, and lines of therapy. The derived tables can serve as inputs to descriptive epidemiology, observational studies, and HEOR analyses.

## Try it in R in five minutes

The [synthetic example](examples/line-of-therapy.R) uses five fictional records. It requires only base R, and can be run directly in RStudio. Open the file and click **Source**, or run the following command from the repository root:

```sh
Rscript examples/line-of-therapy.R
```

Consider two patients with the following treatment histories. Day 0 represents the first observed treatment.

| Patient | Day 0 | Day 21 | Day 42 | Day 56 |
| --- | --- | --- | --- | --- |
| P01 | Regimen A | Regimen A | Regimen B | |
| P02 | Regimen A | | | Regimen A |

For this exercise, a new line begins after a regimen change or a gap that exceeds a prespecified number of days. Compare two possible gap thresholds:

| Allowed gap | P01 last line | P02 last line | Patients reaching line two |
| ---: | ---: | ---: | ---: |
| 42 days | 2 | 2 | 2 of 2 (100%) |
| 60 days | 2 | 1 | 1 of 2 (50%) |

P01 changes regimens, while P02 resumes the same regimen after a 56-day gap. The threshold changes how P02 is classified. The percentage here is illustrative because there are only two fictional patients.

**Discussion questions**

- Why might a gap in the available data occur even if a patient continued treatment?
- Which assumptions would you specify before constructing a real-world second-line cohort?
- How would you assess whether your findings are sensitive to the gap definition?

This simplified demonstration makes the statistical consequences of operational definitions easy to inspect. The full warehouse workflow uses additional study-specific rules for episodes, combination regimens, and treatment settings.

## How the warehouse workflow works

| Stage | Input | Output |
| --- | --- | --- |
| Source mapping | Medication codes, drug descriptions, and configured source fields | Standardized treatment records |
| Treatment episodes | Treatment dates and configured timing rules | Periods of observed treatment |
| Regimen construction | Episodes and study-specific rules | Single-drug and combination regimens |
| Line and setting assignment | Regimens, timing, and classification rules | Sequential treatment lines and setting information |
| Optional adjustments | Configured line-adjustment rules | Refined line-of-therapy table |

The R interface accepts an Excel study configuration workbook and a DBI connection to a compatible warehouse. SQL performs the main transformation operations in the warehouse. Researchers can inspect the intermediate tables and assess how each definition affects the final cohort.

### Install and run

The package is named `LOTAutomater` and exports the `LOTGenerator` R6 class. From a local copy of the repository, install its dependencies in R:

```r
install.packages(c("DBI", "dplyr", "gtools", "R6", "readxl", "rlang"))
```

Then install the package from the repository root:

```sh
R CMD INSTALL .
```

See [the warehouse walkthrough](Implementation.rmd) for the R calls, database connection requirements, and workbook tabs. The full workflow requires mapped source tables and a dedicated writable analysis schema, as its methods create and replace tables.

## Methodological considerations

Treatment records represent observed care and may be incomplete. Line definitions should be prespecified for the indication and data source, including combination-regimen rules, permissible gaps, and changes in treatment. A derived line change may occur for a variety of reasons, and additional evidence is needed to identify disease progression. Cohort-level summaries should account for the observation period, data completeness, and relevant censoring.

For a new study, review derived lines against manually assessed patient timelines and evaluate alternative definitions before using the results. The R package has passed local R package checks and a test of SQL dispatch through the configured connection. The full warehouse workflow requires validation against the intended source tables and database.

## Author

Sharath Chandra Shankar | R, SQL, real-world evidence and applied statistics
