package expo.modules.m3m3updater

import expo.modules.kotlin.exception.CodedException

/** Error with a stable machine-readable code; the JS side maps codes to messages and retry rules. */
internal class UpdaterException(code: String, message: String, cause: Throwable? = null) :
  CodedException(code, message, cause)
