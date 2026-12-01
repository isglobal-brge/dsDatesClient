#' Construct server dates from numeric components
#'
#' @param year.name Server object name or `table$column` reference for the year.
#' @param month.name,day.name Optional component references; NULL and missing
#'   values default to 1.
#' @param hour.name,minute.name,second.name Optional component references for
#'   POSIXct output; NULL and missing values default to 0.
#' @param format Output class: `Date` (default) or `POSIXct` in UTC.
#' @param table.name Explicit target data frame for column addition. Otherwise
#'   all supplied component references must be columns in the same table.
#' @param newobj Output object/column name; default `makeDate.newobj`.
#' @param add_as_column Whether to add/replace a column; default FALSE.
#' @template datasources
#' @return Invisibly NULL. Results stay on each server.
#' @details Supplied component vectors must have equal lengths. Missing years
#'   and invalid dates/times produce NA. Fractional seconds are allowed. Date
#'   output does not accept time components. Useful for OMOP year_of_birth,
#'   month_of_birth and day_of_birth columns.
#' @examples
#' \dontrun{
#' ds.makeDate("person$year_of_birth", "person$month_of_birth",
#'             "person$day_of_birth", newobj = "birth_date", add_as_column = TRUE)
#' }
#' @export
ds.makeDate <- function(year.name, month.name = NULL, day.name = NULL,
                        hour.name = NULL, minute.name = NULL, second.name = NULL,
                        format = "Date", table.name = NULL, newobj = NULL,
                        add_as_column = FALSE, datasources = NULL) {
  .date_client_ref(year.name)
  refs <- Filter(Negate(is.null), list(year.name, month.name, day.name,
                                      hour.name, minute.name, second.name))
  invisible(lapply(refs, .date_client_ref))
  .date_client_choice(format, c("Date", "POSIXct"), "format")
  .date_client_flag(add_as_column)
  if (format == "Date" && any(!vapply(list(hour.name, minute.name, second.name),
                                     is.null, logical(1)))) {
    stop("Time components require POSIXct format", call. = FALSE)
  }
  if (!is.null(table.name)) {
    .date_client_name(table.name)
    if (!add_as_column) stop("table.name requires add_as_column = TRUE", call. = FALSE)
  }
  if (add_as_column && is.null(table.name)) table.name <- .date_client_table(refs, TRUE)
  if (is.null(newobj)) newobj <- "makeDate.newobj"
  .date_client_assign(call("makeDateDS", year.name, month.name, day.name, hour.name,
                           minute.name, second.name, format), newobj, table.name, datasources)
}
