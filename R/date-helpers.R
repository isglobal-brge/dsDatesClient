.date_client_name <- function(x) {
  if (!is.character(x) || is.object(x) || length(x) != 1L || is.na(x) ||
      nchar(x, type = "bytes") > 128L ||
      is.na(iconv(enc2utf8(x), from = "UTF-8", to = "UTF-8", sub = NA)) ||
      !grepl("^[A-Za-z][A-Za-z0-9._]*$", x) ||
      make.names(x) != x) {
    stop("Use a simple object or column name", call. = FALSE)
  }
  x
}

.date_client_ref <- function(x) {
  if (!is.character(x) || is.object(x) || length(x) != 1L || is.na(x) ||
      !nzchar(x) || nchar(x, type = "bytes") > 256L ||
      is.na(iconv(enc2utf8(x), from = "UTF-8", to = "UTF-8", sub = NA))) {
    stop("Use an object name or table$column reference", call. = FALSE)
  }
  parts <- strsplit(x, "$", fixed = TRUE)[[1L]]
  if (length(parts) > 2L || endsWith(x, "$")) {
    stop("Use an object name or table$column reference", call. = FALSE)
  }
  invisible(lapply(parts, .date_client_name))
  parts
}

.date_client_flag <- function(x) {
  if (!is.logical(x) || length(x) != 1L || is.na(x)) {
    stop("Expected one TRUE or FALSE value", call. = FALSE)
  }
  x
}

.date_client_choice <- function(x, choices, argument) {
  if (!is.character(x) || length(x) != 1L || is.na(x) || !x %in% choices) {
    stop(paste(argument, "must be one of", paste(choices, collapse = ", ")), call. = FALSE)
  }
  x
}

.date_client_iso <- function(x) {
  if (!is.character(x) || anyNA(x) ||
      any(!grepl("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", x))) {
    stop("Dates must use valid YYYY-MM-DD values", call. = FALSE)
  }
  dates <- suppressWarnings(as.Date(x, format = "%Y-%m-%d"))
  if (anyNA(dates) || any(format(dates, "%Y-%m-%d") != x)) {
    stop("Dates must use valid YYYY-MM-DD values", call. = FALSE)
  }
  dates
}

.date_client_table <- function(refs, required = FALSE) {
  parts <- lapply(refs, .date_client_ref)
  columns <- vapply(parts, length, integer(1)) == 2L
  tables <- vapply(parts, `[`, character(1), 1L)
  if (all(columns) && length(unique(tables)) == 1L) return(tables[1L])
  if (required || any(columns)) {
    stop("Column inputs must come from the same table; specify table.name where available",
         call. = FALSE)
  }
  NULL
}

.date_client_assign <- function(value, newobj, table.name, datasources) {
  .date_client_name(newobj)
  target <- newobj
  if (!is.null(table.name)) {
    .date_client_name(table.name)
    target <- table.name
    value <- as.call(c(as.list(value), list(table.name = table.name, column.name = newobj)))
  }
  if (is.null(datasources)) datasources <- DSI::datashield.connections_find()
  if (!is.list(datasources) || !length(datasources) ||
      !all(vapply(datasources, function(x) methods::is(x, "DSConnection"), logical(1)))) {
    stop("datasources must be a non-empty list of DSConnection objects", call. = FALSE)
  }
  DSI::datashield.assign(datasources, target, value, async = FALSE)
  invisible(NULL)
}
