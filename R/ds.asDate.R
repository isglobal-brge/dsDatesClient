#' Convert a server vector to Date
#'
#' @param x.name Server object name or simple `table$column` reference.
#' @param format NULL for ISO YYYY-MM-DD dates, or one strptime format string.
#'   Encoded as UTF-8 text bytes for transport; never serialized R objects.
#' @param origin NULL for 1970-01-01, or an origin in YYYY-MM-DD format for numeric
#'   days. Character inputs are parsed using `format`.
#' @param newobj Output object/column name; default `asDate.newobj`.
#' @template add_as_column
#' @template datasources
#' @return Invisibly NULL. Results stay on each server.
#' @details Plain Date columns, including dsOMOP outputs, need no conversion but
#'   are accepted. Invalid dates become NA. Formats are limited to 128 UTF-8
#'   bytes and the server's `nfilter.string` (default 80). Standard date/time
#'   directives and `%OS` with optional precision 0 to 6 are supported; control
#'   characters, `%n`, `%t`, and other E/O modifiers are rejected by the server.
#'   Install with dsDates 0.0.6 or later; the previous serialization protocol
#'   is incompatible.
#' @examples
#' \dontrun{
#' ds.asDate("visits$date_text", format = "%d/%m/%Y", newobj = "visit_date")
#' }
#' @export
ds.asDate <- function(x.name, format = NULL, origin = NULL, newobj = NULL,
                      add_as_column = TRUE, datasources = NULL) {
  .date_client_ref(x.name)
  .date_client_flag(add_as_column)
  if (!is.null(origin)) {
    if (length(origin) != 1L) stop("origin must be one ISO date", call. = FALSE)
    .date_client_iso(origin)
  }
  format <- .encode_date_format(format)
  if (is.null(newobj)) newobj <- "asDate.newobj"
  table <- if (add_as_column) .date_client_table(list(x.name)) else NULL
  .date_client_assign(call("asDateDS", x.name, format, origin), newobj, table, datasources)
}
