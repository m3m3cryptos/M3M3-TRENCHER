package expo.modules.m3m3updater

import android.app.PendingIntent
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.ApplicationInfo
import android.content.pm.PackageInstaller
import android.os.Build
import androidx.core.content.ContextCompat
import androidx.core.content.IntentCompat
import java.io.File
import java.security.MessageDigest
import java.security.SecureRandom

/**
 * Installs one verified APK through the PackageInstaller session API and reports the outcome as events.
 *
 * Hardening: the status receiver is registered NOT_EXPORTED on every API level, the PendingIntent is explicit (our
 * package) and carries a random per-session nonce plus the session id, and a broadcast that does not carry both is
 * ignored. The confirmation intent supplied by the system is launched only if it resolves to a system app, after
 * URI-permission grant flags are stripped.
 */
internal class ApkInstaller(
  private val context: Context,
  private val emit: (status: String, message: String?, code: Int?) -> Unit,
) {
  private val action = "${context.packageName}.m3m3updater.INSTALL_STATUS"
  private val lock = Any()

  @Volatile private var receiver: BroadcastReceiver? = null

  @Volatile private var sessionId: Int = -1

  @Volatile private var nonce: String? = null

  /** Confirmation screen that could not be shown yet (app in background) or that the user asked to see again. */
  @Volatile private var pendingConfirm: Intent? = null

  /**
   * Refuses (throws) unless the file is this app, signed by the same certificates, with a newer versionCode.
   * `expectedSha256` / `expectedSize` are checked again on the bytes streamed into the session, before commit.
   */
  fun install(file: File, expectedSha256: String, expectedSize: Long) {
    val identity = ApkInspector.inspect(context, file)
    if (!identity.matchesInstalled) throw UpdaterException("APK_IDENTITY_MISMATCH", "Package name or signing certificate differs from the installed app")
    if (identity.versionCode <= identity.installedVersionCode) throw UpdaterException("APK_NOT_NEWER", "APK versionCode ${identity.versionCode} is not newer than ${identity.installedVersionCode}")

    release()
    val installer = context.packageManager.packageInstaller
    // Sessions left behind by earlier failed attempts.
    installer.mySessions.forEach { runCatching { installer.abandonSession(it.sessionId) } }

    val params = PackageInstaller.SessionParams(PackageInstaller.SessionParams.MODE_FULL_INSTALL)
    params.setAppPackageName(context.packageName)
    params.setSize(file.length())
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
      // Needs UPDATE_PACKAGES_WITHOUT_USER_ACTION to take effect; lets the system skip the confirmation when this
      // app is already the installer of record (device dependent). Otherwise the confirmation screen appears.
      params.setRequireUserAction(PackageInstaller.SessionParams.USER_ACTION_NOT_REQUIRED)
    }

    val id = installer.createSession(params)
    try {
      val token = newNonce()
      synchronized(lock) {
        sessionId = id
        nonce = token
      }
      registerReceiver()
      installer.openSession(id).use { session ->
        val digest = MessageDigest.getInstance("SHA-256")
        var copied = 0L
        file.inputStream().use { input ->
          session.openWrite("m3m3-update.apk", 0, file.length()).use { out ->
            val buffer = ByteArray(64 * 1024)
            while (true) {
              val read = input.read(buffer)
              if (read < 0) break
              digest.update(buffer, 0, read)
              out.write(buffer, 0, read)
              copied += read
            }
            session.fsync(out)
          }
        }
        // Same stream that went into the session: nothing is committed unless it is the announced file.
        if (copied != expectedSize) throw UpdaterException("SIZE_MISMATCH", "Streamed $copied bytes, expected $expectedSize")
        if (digest.digest().toHex() != expectedSha256.lowercase()) throw UpdaterException("HASH_MISMATCH", "Streamed bytes do not match the announced SHA-256")
        val intent = Intent(action).setPackage(context.packageName).putExtra(EXTRA_NONCE, token)
        // PackageInstaller fills in extras, so the PendingIntent must be mutable on API 31+.
        val flags = PendingIntent.FLAG_UPDATE_CURRENT or if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) PendingIntent.FLAG_MUTABLE else 0
        session.commit(PendingIntent.getBroadcast(context, id, intent, flags).intentSender)
      }
    } catch (t: Throwable) {
      runCatching { installer.abandonSession(id) }
      release()
      throw if (t is UpdaterException) t else UpdaterException("INSTALL_FAILED", t.message ?: "could not start the install", t)
    }
  }

  /** Abandons nothing by itself; drops the receiver and any stored confirmation. Safe to call repeatedly. */
  fun release() {
    val stale = synchronized(lock) {
      pendingConfirm = null
      nonce = null
      sessionId = -1
      receiver.also { receiver = null }
    }
    stale?.let { runCatching { context.unregisterReceiver(it) } }
  }

  /** Abandons the live session (timeout / user retry) and releases the receiver. */
  fun cancelSession() {
    val id = sessionId
    release()
    if (id >= 0) runCatching { context.packageManager.packageInstaller.abandonSession(id) }
  }

  /** Shows the stored confirmation again. Returns false when there is none or it could not be launched. */
  fun reopenConfirmation(): Boolean = launchPending()

  /** App returned to the foreground: a confirmation that was blocked in the background is shown now. */
  fun onForeground() {
    if (pendingConfirm != null) launchPending()
  }

  private fun newNonce(): String {
    val bytes = ByteArray(16)
    SecureRandom().nextBytes(bytes)
    return bytes.toHex()
  }

  private fun registerReceiver() {
    val r = object : BroadcastReceiver() {
      override fun onReceive(ctx: Context, intent: Intent) = handle(intent)
    }
    synchronized(lock) {
      receiver = r
    }
    ContextCompat.registerReceiver(context, r, IntentFilter(action), ContextCompat.RECEIVER_NOT_EXPORTED)
  }

  private fun handle(intent: Intent) {
    val expectedNonce = nonce
    val expectedSession = sessionId
    // Spoofed or stale broadcasts (wrong nonce or session) are ignored silently.
    if (expectedNonce == null || intent.getStringExtra(EXTRA_NONCE) != expectedNonce) return
    if (intent.getIntExtra(PackageInstaller.EXTRA_SESSION_ID, -2) != expectedSession) return

    val status = intent.getIntExtra(PackageInstaller.EXTRA_STATUS, PackageInstaller.STATUS_FAILURE)
    val message = intent.getStringExtra(PackageInstaller.EXTRA_STATUS_MESSAGE)
    when (status) {
      PackageInstaller.STATUS_PENDING_USER_ACTION -> {
        val confirm = IntentCompat.getParcelableExtra(intent, Intent.EXTRA_INTENT, Intent::class.java)
        if (confirm == null || !isTrustedConfirmation(confirm)) {
          emit("failure", "The system confirmation screen is missing or not trusted", status)
          release()
          return
        }
        confirm.flags = confirm.flags and GRANT_FLAGS.inv()
        confirm.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        pendingConfirm = confirm
        emit("pending", message, status)
        // If this fails (background start limits on API 29+) it stays pending and is launched on foreground.
        launchPending()
      }
      PackageInstaller.STATUS_SUCCESS -> {
        emit("success", message, status)
        release()
      }
      PackageInstaller.STATUS_FAILURE_ABORTED -> {
        emit("aborted", message, status)
        release()
      }
      else -> {
        emit("failure", message, status)
        release()
      }
    }
  }

  /** Only an activity of a system app (the package installer) may be launched from the status broadcast. */
  private fun isTrustedConfirmation(confirm: Intent): Boolean {
    val pm = context.packageManager
    val resolved = pm.resolveActivity(confirm, 0)?.activityInfo ?: return false
    val flags = resolved.applicationInfo?.flags ?: return false
    return flags and ApplicationInfo.FLAG_SYSTEM != 0
  }

  private fun launchPending(): Boolean {
    val confirm = pendingConfirm ?: return false
    return try {
      context.startActivity(confirm)
      true
    } catch (t: Throwable) {
      false // stays pending
    }
  }

  private companion object {
    const val EXTRA_NONCE = "m3m3.updater.nonce"
    const val GRANT_FLAGS = Intent.FLAG_GRANT_READ_URI_PERMISSION or Intent.FLAG_GRANT_WRITE_URI_PERMISSION or
      Intent.FLAG_GRANT_PERSISTABLE_URI_PERMISSION or Intent.FLAG_GRANT_PREFIX_URI_PERMISSION
  }
}
