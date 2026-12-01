test_that("one strict DSLite site handles all clients and keeps records on the server", {
  skip_if_not_installed("DSLite")
  skip_if_not_installed("dsDates", "0.0.6")
  run <- function() {
    old <- options(datashield.env = environment(), datashield.progress = FALSE,
                   datashield.errors.print = FALSE, datashield.privacyControlLevel = "permissive",
                   nfilter.subset = 3, nfilter.string = 80)
    on.exit(options(old), add = TRUE)
    home <- tempfile("dsdates-dslite-")
    on.exit(unlink(home, recursive = TRUE), add = TRUE)
    dates <- rep(as.Date(c("2020-02-29", "2021-03-01", NA)), each = 3)
    D <- data.frame(d = dates, end = dates + 10, text = format(dates, "%d/%m/%Y"),
                    y = rep(c(2020, 2021, NA), each = 3),
                    m = rep(c(2, 3, NA), each = 3), day = rep(c(29, 1, NA), each = 3))
    config <- DSLite::defaultDSConfiguration(include = "dsDates")
    expect_equal(nrow(config$AggregateMethods), 0)
    expect_setequal(config$AssignMethods$name,
                    c("asDateDS", "makeDateDS", "dateDiffDS", "subsetByDateDS", "addDateColumnDS"))
    server <- DSLite::newDSLiteServer(tables = list(D = D), config = config,
                                      strict = TRUE, home = home)
    conn <- DSI::dsConnect(DSLite::DSLite(), name = "site", url = "server")
    on.exit(DSI::dsDisconnect(conn), add = TRUE)
    conns <- list(site = conn)
    DSI::dsAssignTable(conn, "D", "D")
    # Inspect the test server directly; no row-level aggregate is registered.
    get <- function(name) server$getSessionData(conn@sid, name)

    expect_null(ds.asDate("D$text", format = "%d/%m/%Y", newobj = "parsed", datasources = conns))
    expect_identical(get("D")$parsed, dates)
    ds.asDate("D$d", newobj = "copied", add_as_column = FALSE, datasources = conns)
    expect_identical(get("copied"), dates)
    ds.makeDate("D$y", "D$m", "D$day", newobj = "made", add_as_column = TRUE, datasources = conns)
    expect_identical(get("D")$made, dates)
    ds.makeDate("D$y", format = "POSIXct", newobj = "stamp", datasources = conns)
    expect_identical(class(get("stamp")), c("POSIXct", "POSIXt"))
    expect_identical(attr(get("stamp"), "tzone"), "UTC")
    ds.dateDiff("D$d", "D$end", newobj = "days", datasources = conns)
    expect_identical(get("D")$days, rep(c(10, 10, NA_real_), each = 3))
    ds.dateDiff("D$d", "D$end", unit = "months", newobj = "months", add_as_column = FALSE, datasources = conns)
    expect_identical(get("months"), rep(c(10, 10, NA_real_), each = 3) / 30.44)
    ds.dateDiff("D$d", "D$end", unit = "years", as_integer = TRUE,
                newobj = "years", add_as_column = FALSE, datasources = conns)
    expect_identical(get("years"), rep(c(0L, 0L, NA_integer_), each = 3))
    ds.subsetByDate("D", "d", day = 29, month = 2, year = 2020, newobj = "subset", datasources = conns)
    expect_identical(get("subset"), get("D")[1:3, , drop = FALSE])
    ds.subsetByDate("D", "d", month = c(2, 3), newobj = "both", datasources = conns)
    expect_identical(get("both"), get("D")[1:6, , drop = FALSE])
    ds.subsetByDate("D", "d", range = c("2021-03-01", "2021-03-01"), newobj = "ranged", datasources = conns)
    expect_identical(get("ranged"), get("D")[4:6, , drop = FALSE])
    expect_ds_error <- function(expr, pattern) {
      expect_error(force(expr), "DataSHIELD errors")
      expect_match(paste(unlist(suppressMessages(DSI::datashield.errors())), collapse = " "), pattern)
    }
    before <- get("subset")
    expect_ds_error(ds.subsetByDate("D", "d", year = 1999, newobj = "subset", datasources = conns), "nfilter.subset")
    expect_identical(get("subset"), before)
    expect_false(any(grepl("comparator", server$symbols(conn@sid))))
    for (method in config$AssignMethods$name) {
      expect_ds_error(DSI::datashield.aggregate(conns, call(method, "D")), "does not allow")
    }
    expect_ds_error(DSI::datashield.aggregate(conns, quote(D)), "[Aa]ggregat|[Ee]xpression")
    expect_ds_error(DSI::datashield.assign(conns, "attack", call("asDateDS", "D$d", "00")), "format")
    expect_ds_error(DSI::datashield.assign(conns, "attack", call("asDateDS", "system('id')")), "simple object|Syntax error")
    options(datashield.privacyControlLevel = "strict")
    expect_ds_error(ds.subsetByDate("D", "d", year = 2020, datasources = conns), "permissive")
    expect_ds_error(ds.asDate("D$d", newobj = "blocked", datasources = conns), "permissive")
  }
  run()
})
