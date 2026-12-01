#' Compute absolute differences between server Date vectors
#'
#' @param time1,time2 Server object names or simple `table$column` references to
#'   Date vectors, including dsOMOP Date columns.
#' @param unit One of `days`, `months` or `years`; default `days`.
#' @param as_integer Whether to truncate the result to integers; default FALSE.
#' @param newobj Output object/column name; default `dateDiff`.
#' @template add_as_column
#' @template datasources
#' @return Invisibly NULL. Results stay on each server.
#' @details Input lengths must match. Months and years divide absolute days by
#'   30.44 and 365.25 respectively, so they are approximate durations rather than
#'   calendar intervals. Missing dates stay missing. Automatic column addition
#'   requires both inputs to be columns of the same table. Standalone vectors
#'   produce a standalone result.
#' @examples
#' \dontrun{
#' ds.dateDiff("visits$start_date", "visits$end_date", newobj = "duration_days")
#' }
#' @export
ds.dateDiff <- function(time1, time2, unit = "days", as_integer = FALSE,
                        newobj = NULL, add_as_column = TRUE, datasources = NULL) {
  .date_client_ref(time1)
  .date_client_ref(time2)
  .date_client_choice(unit, c("days", "months", "years"), "unit")
  .date_client_flag(as_integer)
  .date_client_flag(add_as_column)
  if (is.null(newobj)) newobj <- "dateDiff"
  table <- if (add_as_column) .date_client_table(list(time1, time2)) else NULL
  .date_client_assign(call("dateDiffDS", time1, time2, unit, as_integer),
                      newobj, table, datasources)
}
