#' Subset a server data frame using a Date column
#'
#' @param x.name Name of a plain server data frame.
#' @param date_column Name of its Date column, including plain dsOMOP Dates.
#' @param day,month,year Optional integer vectors of days (1-31), months (1-12)
#'   and years (1-9999). Supplied components are combined with AND.
#' @param range Inclusive start/end dates as two YYYY-MM-DD strings. Cannot be
#'   combined with day/month/year.
#' @param newobj Output data frame name; default `dateSubset`.
#' @template datasources
#' @return Invisibly NULL. The subset stays on each server.
#' @details Missing dates are excluded. The server enforces `nfilter.subset`
#'   (default 3) on the selection and any non-empty complement, and blocks empty
#'   selections. Subsetting requires permissive `datashield.privacyControlLevel`.
#'   No counts or row indicators are returned to the analyst.
#' @examples
#' \dontrun{
#' ds.subsetByDate("visits", "start_date", year = 2020, newobj = "visits2020")
#' ds.subsetByDate("visits", "start_date",
#'                 range = c("2020-01-01", "2020-12-31"), newobj = "visits2020")
#' }
#' @export
ds.subsetByDate <- function(x.name, date_column, day = NULL, month = NULL,
                            year = NULL, range = NULL, newobj = NULL, datasources = NULL) {
  .date_client_name(x.name)
  .date_client_name(date_column)
  selection <- function(x, upper) {
    if (is.null(x)) return(NULL)
    if (!is.numeric(x) || is.object(x) || !is.null(dim(x)) || !length(x) ||
        length(x) > 128L || anyNA(x) ||
        any(!is.finite(x) | x != floor(x) | x < 1 | x > upper)) {
      stop("Date selections must be valid integer vectors", call. = FALSE)
    }
    paste(as.integer(x), collapse = ",")
  }
  day <- selection(day, 31)
  month <- selection(month, 12)
  year <- selection(year, 9999)
  has.components <- any(!vapply(list(day, month, year), is.null, logical(1)))
  if (!is.null(range)) {
    if (has.components) stop("Use range or day/month/year, not both", call. = FALSE)
    if (length(range) != 2L) stop("range must contain two ISO dates", call. = FALSE)
    dates <- .date_client_iso(range)
    if (dates[1L] > dates[2L]) stop("range must be in ascending order", call. = FALSE)
    range <- paste(range, collapse = ",")
  } else if (!has.components) {
    stop("Supply day, month, year or range", call. = FALSE)
  }
  if (is.null(newobj)) newobj <- "dateSubset"
  value <- call("subsetByDateDS", x.name, date_column, day, month, year, range,
                return.data.frame = TRUE)
  .date_client_assign(value, newobj, NULL, datasources)
}
