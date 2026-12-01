# Encode text bytes, not a serialized R object. Hex survives the DS parser.
.encode_date_format <- function(format) {
  if (is.null(format)) return(NULL)
  if (!is.character(format) || length(format) != 1L || is.na(format) ||
      !nzchar(format)) {
    stop("format must be one non-empty character string", call. = FALSE)
  }
  value <- enc2utf8(format)
  if (is.na(iconv(value, from = "UTF-8", to = "UTF-8", sub = NA)) ||
      nchar(value, type = "bytes") > 128L || grepl("[[:cntrl:]]", value)) {
    stop("format must be printable UTF-8 text of at most 128 bytes", call. = FALSE)
  }
  paste(sprintf("%02x", as.integer(charToRaw(value))), collapse = "")
}
