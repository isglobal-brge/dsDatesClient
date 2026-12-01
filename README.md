# dsDatesClient 0.0.2

Date operations on DataSHIELD servers, using DSI. Supports plain `Date` columns
from dsOMOP without a dsDates-specific class or attribute.

## Install

```r
install.packages("DSI")
install.packages("/path/to/dsDatesClient", repos = NULL, type = "source")
```

The only runtime dependencies are DSI and R's standard methods package. Neither
sf, wkb, lubridate nor dsBaseClient is required. Install dsDates 0.0.6 or later
on the servers and refresh its assign-method registrations before using this
client. The old serialized-format protocol is incompatible. The server needs
only base R; dsBase is not required for these operations.

## Use existing dsOMOP dates

Assume `conns` contains logged-in DSI connections and `visits` is a server data
frame with plain `start_date` and `end_date` columns:

```r
library(dsDatesClient)

# Add duration_days to visits. Missing dates give missing durations.
ds.dateDiff("visits$start_date", "visits$end_date",
            newobj = "duration_days", datasources = conns)

# Or keep a standalone server vector. Months/years are approximate durations.
ds.dateDiff("visits$start_date", "visits$end_date", unit = "years",
            as_integer = TRUE, newobj = "duration_years",
            add_as_column = FALSE, datasources = conns)

# Each operation creates a server data frame, subject to disclosure thresholds.
ds.subsetByDate("visits", "start_date", year = 2020, month = c(1, 2),
                newobj = "early2020", datasources = conns)
ds.subsetByDate("visits", "start_date",
                range = c("2020-01-01", "2020-12-31"),
                newobj = "visits2020", datasources = conns)

# Parse text only when needed. Formats travel as text bytes, not R objects.
ds.asDate("visits$date_text", format = "%d/%m/%Y",
          newobj = "parsed_date", datasources = conns)

# Construct a birth date from OMOP numeric components.
ds.makeDate("person$year_of_birth", "person$month_of_birth",
            "person$day_of_birth", newobj = "birth_date",
            add_as_column = TRUE, datasources = conns)
```

The functions return invisibly NULL; the data stays on each server. Use your
approved DataSHIELD aggregate tools to analyse results. DSI reports server
failures through its usual errors; use `DSI::datashield.errors()` for details.
A multi-site assignment can succeed at some sites and fail at others; inspect
those errors before proceeding.

References must be simple ASCII object names starting with a letter, or
`table$column`. Dots and underscores are allowed after the first character.
Column addition replaces an existing column of the requested name and uses a
single assignment without temporary objects. Date differences only infer a
target table when both columns come from the same table. `ds.makeDate()` accepts
an explicit `table.name` for other arrangements. Input lengths must match.

Invalid dates become NA; missing month/day default to 1 and missing time fields
to 0; missing years stay missing. Use `format = "POSIXct"` in `ds.makeDate()` for
UTC timestamps. `ds.dateDiff()` and `ds.subsetByDate()` require plain Dates.
Coarse dsOMOP month/year labels are not Dates; choose their plain-Date siblings.

Subsetting excludes missing dates. Ranges are inclusive and cannot be combined
with day/month/year selectors. The server checks `nfilter.subset` on both the
selection and its non-empty complement (default 3); empty selections are
blocked. Subsetting and column addition require the server's permissive privacy
mode. The server bounds format text by `nfilter.string` (default 80) as well as
128 UTF-8 bytes. Standard date/time directives and `%OS` precision are supported;
control directives and other E/O modifiers are rejected.

## Micro-tests

Install dsDates, DSLite and testthat as test dependencies, then run:

```r
testthat::test_local("dsDatesClient")
```

There is one tiny, one-site round trip through all four client functions with
DSLite's strict parser. It registers only dsDates assign methods and never adds
a raw-data aggregate method. Assertions inspect the local test server directly.
