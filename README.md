# dsDatesClient

`dsDatesClient` requests date conversion, construction, absolute differences and
date-based subsets on [DataSHIELD](https://www.datashield.org/) servers through
DSI. Its companion [dsDates](https://github.com/isglobal-brge/dsDates) executes
the operations and keeps all resulting vectors and data frames on the server.
Plain `Date` columns, including dsOMOP outputs, work directly.

## Installation and matching versions

| Role | Install | Compatible release |
| --- | --- | --- |
| Analyst | dsDatesClient on your computer | **0.0.2** |
| DataSHIELD administrator | dsDates in the server's R environment | **0.0.6** |

The release numbers differ; use this compatible pair and upgrade both together.
The previous serialized-format protocol is incompatible.

```r
install.packages("remotes")
remotes::install_github("isglobal-brge/dsDatesClient", ref = "0.0.2")
```

DSI and R's standard methods package are the runtime dependencies. Use the DSI
driver and login procedure for your server; for Opal install `DSOpal` and follow
the [DataSHIELD connection guide](https://opaldoc.obiba.org/en/latest/r-user-guide/datashield.html).

Administrators install **dsDates 0.0.6** through Opal's DataSHIELD package UI or
`opalr::dsadmin.install_github_package()`, then publish its five **assign-only**
methods. Remove the old dsDates `cbind` registration and retain the shared
privacy options. See the [server installation and privacy instructions](https://github.com/isglobal-brge/dsDates#datashield-administrators)
for Opal/Rock clusters and Armadillo profiles. Installing the client alone does
not update the servers.

## Analyst quick start

Assume `conns` contains logged-in DSI connections and `visits` is a server data
frame with plain `start_date` and `end_date` Date columns.

```r
library(dsDatesClient)

# Add an absolute duration in days to visits on each server.
ds.dateDiff("visits$start_date", "visits$end_date",
            newobj = "duration_days", datasources = conns)

# Create a server subset; disclosure thresholds apply.
ds.subsetByDate("visits", "start_date",
                range = c("2020-01-01", "2020-12-31"),
                newobj = "visits2020", datasources = conns)
```

Use `ds.asDate()` for text conversion and `ds.makeDate()` for numeric date
components. All four functions return invisibly `NULL`; results remain on the
servers. See [date operations and compatibility](inst/doc/date-operations.md)
for examples, missing values and column replacement. The
[OMOP dates tutorial](https://isglobal-brge.github.io/dsOMOPClient/articles/book-09-dates.html)
explains the date representations available from dsOMOP; it is not a prerequisite
for using dsDatesClient with other DataSHIELD data frames.

## Privacy and compatibility

Subsetting and column addition require the server's permissive privacy mode.
The server applies `nfilter.subset` to selections and non-empty complements,
blocks empty subsets and bounds format text by `nfilter.string` and 128 UTF-8
bytes. Use separately approved aggregate methods to analyse the assigned
objects; they need their own disclosure filters.

References must be simple object names or `table$column`, and input lengths
must match. Invalid or missing dates produce `NA`; months and years are
approximate durations of 30.44 and 365.25 days. Use plain Dates rather than
coarse dsOMOP month/year labels. A multi-site assignment can succeed at some
sites and fail at others: inspect `DSI::datashield.errors()` before proceeding.

- [Detailed usage and privacy notes](inst/doc/date-operations.md)
- [Server configuration](https://github.com/isglobal-brge/dsDates)
- [NEWS](NEWS.md) and [GitHub releases](https://github.com/isglobal-brge/dsDatesClient/releases)

## Licence, citation and support

Licensed under [MIT](LICENSE.md). Use `citation("dsDatesClient")` for the
installed version and cite `dsDates` for the server package. Report problems or
feature requests in [GitHub issues](https://github.com/isglobal-brge/dsDatesClient/issues),
with versions and a synthetic example without credentials or patient records.

## Authors

Xavier Escribà-Montagut, David Sarrat González and Juan R González (Bioinformatics Research Group in Epidemiology, ISGlobal).

## Acknowledgements

We acknowledge the support of the Wellcome Trust pilot and of the project “Piloting Federated Learning to Re-design Health Data Systems in Africa”.
