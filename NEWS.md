# dsDatesClient 0.0.2

- Encode format strings as UTF-8 text bytes using base R; remove sf and the
  serialized-object protocol. Requires matching dsDates 0.0.6 server methods.
- Remove dsBaseClient and undeclared stringr/lubridate/unqualified ds.* calls.
  Runtime dependencies are DSI and the standard methods package only.
- Accept plain dsOMOP Date columns directly for differences and subsetting.
- Use explicit assign methods for every operation, with single-assignment column
  addition and no comparator/temporary objects or analyst-side row counts.
- Validate object references, flags, ranges, selectors and target tables before
  assignment; reject ambiguous cross-table column addition and mixed filters.
- Reject malformed reference encodings without parser warnings, following an
  independent privacy review.
- Document missing-value handling, approximate month/year durations, server
  disclosure settings, installation and the coordinated protocol upgrade.
- Replace permissive DSLite/raw-aggregate tests with one strict one-site round
  trip through every client function, plus small argument-validation tests.
- Set proper package metadata and identify authors from repository history.
