package expo.modules.m3m3updater

import java.io.File
import java.io.FileOutputStream
import java.io.IOException
import java.net.HttpURLConnection
import java.net.URL
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Resumable GET of one APK. Streams to `<target>.part` and renames to `<target>` when the size is exact.
 * It is not a general HTTP client: GET only, no redirects (the Bearer token must never leave the server the
 * user typed), identity encoding, one transfer at a time.
 */
internal class ApkDownloader {
  private val running = AtomicBoolean(false)

  @Volatile private var cancelled = false

  @Volatile private var connection: HttpURLConnection? = null

  fun cancel() {
    cancelled = true
    connection?.disconnect()
  }

  /** Reserves the downloader and clears a stale cancel. Call before starting the worker thread, so a cancel that arrives later is never lost. */
  fun begin() {
    if (!running.compareAndSet(false, true)) throw UpdaterException("BUSY", "A download is already running")
    cancelled = false
  }

  /** Must follow [begin]. Returns the final file size. Throws [UpdaterException] with a stable code on any failure. */
  fun download(
    url: String,
    target: File,
    bearerToken: String,
    expectedSize: Long,
    onProgress: (downloaded: Long, total: Long) -> Unit,
  ): Long {
    try {
      if (!url.startsWith("http://") && !url.startsWith("https://")) throw UpdaterException("BAD_URL", "Only http(s) URLs are allowed")
      if (expectedSize <= 0) throw UpdaterException("BAD_SIZE", "Expected size must be positive")
      if (target.isFile && target.length() == expectedSize) return expectedSize
      val part = File(target.path + ".part")
      target.parentFile?.mkdirs()
      var retriedFromZero = false
      while (true) {
        if (part.isFile && part.length() > expectedSize) part.delete()
        val offset = if (part.isFile) part.length() else 0L
        if (offset == expectedSize) break
        when (transfer(url, part, offset, bearerToken, expectedSize, onProgress)) {
          Outcome.DONE -> break
          Outcome.RESTART -> {
            if (retriedFromZero) throw UpdaterException("RANGE_REJECTED", "Server rejected the range twice")
            retriedFromZero = true
            part.delete()
          }
        }
      }
      if (part.length() != expectedSize) throw UpdaterException("INCOMPLETE", "Download ended early (${part.length()} of $expectedSize bytes)")
      target.delete()
      if (!part.renameTo(target)) throw UpdaterException("RENAME_FAILED", "Could not finalise the downloaded file")
      return target.length()
    } finally {
      connection = null
      running.set(false)
    }
  }

  private enum class Outcome { DONE, RESTART }

  private fun transfer(
    url: String,
    part: File,
    offset: Long,
    bearerToken: String,
    expectedSize: Long,
    onProgress: (Long, Long) -> Unit,
  ): Outcome {
    val conn = URL(url).openConnection() as HttpURLConnection
    connection = conn
    try {
      conn.requestMethod = "GET"
      conn.instanceFollowRedirects = false
      conn.useCaches = false
      conn.connectTimeout = 15_000
      conn.readTimeout = 30_000
      conn.setRequestProperty("Accept", "application/vnd.android.package-archive")
      conn.setRequestProperty("Accept-Encoding", "identity")
      conn.setRequestProperty("Authorization", "Bearer $bearerToken")
      if (offset > 0) conn.setRequestProperty("Range", "bytes=$offset-")
      val code = try {
        conn.responseCode
      } catch (e: IOException) {
        throw if (cancelled) UpdaterException("CANCELLED", "Download cancelled", e) else UpdaterException("NETWORK", e.message ?: "network error", e)
      }
      val append: Boolean
      when {
        code == 206 -> {
          val range = Regex("""bytes (\d+)-(\d+)/(\d+)""").matchEntire(conn.getHeaderField("Content-Range") ?: "")
            ?: throw UpdaterException("BAD_RESPONSE", "Missing or invalid Content-Range")
          val (start, _, total) = range.destructured
          if (start.toLong() != offset || total.toLong() != expectedSize) throw UpdaterException("SIZE_MISMATCH", "Server range does not match the expected file")
          append = true
        }
        code == 200 -> {
          if (conn.contentLengthLong != expectedSize) throw UpdaterException("SIZE_MISMATCH", "Server size ${conn.contentLengthLong} differs from $expectedSize")
          append = false // the server ignored Range: start over
        }
        code == 416 && offset > 0 -> return Outcome.RESTART
        code in 300..399 -> throw UpdaterException("UNEXPECTED_REDIRECT", "Redirects are not followed")
        else -> throw UpdaterException("HTTP_$code", "Server answered $code")
      }
      var written = if (append) offset else 0L
      try {
        FileOutputStream(part, append).use { out ->
          conn.inputStream.use { input ->
            val buffer = ByteArray(64 * 1024)
            var lastEmit = 0L
            onProgress(written, expectedSize)
            while (true) {
              if (cancelled) throw UpdaterException("CANCELLED", "Download cancelled")
              val read = input.read(buffer)
              if (read < 0) break
              out.write(buffer, 0, read)
              written += read
              if (written > expectedSize) throw UpdaterException("SIZE_MISMATCH", "Server sent more than the expected size")
              val now = System.nanoTime()
              if (now - lastEmit > 250_000_000L) {
                lastEmit = now
                onProgress(written, expectedSize)
              }
            }
            out.fd.sync()
          }
        }
      } catch (e: IOException) {
        throw if (cancelled) UpdaterException("CANCELLED", "Download cancelled", e) else UpdaterException("NETWORK", e.message ?: "network error", e)
      }
      onProgress(written, expectedSize)
      return Outcome.DONE
    } finally {
      conn.disconnect()
    }
  }
}
