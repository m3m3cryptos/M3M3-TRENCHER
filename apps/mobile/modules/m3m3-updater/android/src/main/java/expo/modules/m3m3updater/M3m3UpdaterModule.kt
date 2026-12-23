package expo.modules.m3m3updater

import android.content.Context
import android.content.Intent
import android.net.ConnectivityManager
import android.net.Uri
import android.os.Build
import android.provider.Settings
import expo.modules.kotlin.Promise
import expo.modules.kotlin.exception.Exceptions
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import java.io.File
import kotlin.concurrent.thread

/**
 * Self-updater for the sideloaded app: resumable APK download, streaming SHA-256, APK identity check and install
 * through PackageInstaller. It has no other capability (no shell, no root, no device admin).
 * All file arguments must live inside the app's own `cache/m3m3-update` directory.
 */
class M3m3UpdaterModule : Module() {
  private val context: Context
    get() = appContext.reactContext ?: throw Exceptions.ReactContextLost()

  private val downloader = ApkDownloader()
  @Volatile private var installer: ApkInstaller? = null
  private val installerLock = Any()

  private fun updateDir(): File = File(context.cacheDir, "m3m3-update").also { it.mkdirs() }

  /** Resolves `path` and refuses anything outside the update directory (also after `..` and symlinks). */
  private fun checked(path: String): File {
    val dir = updateDir().canonicalFile
    val file = File(path).canonicalFile
    if (file.parentFile != dir) throw UpdaterException("PATH_NOT_ALLOWED", "Path is outside the update directory")
    return file
  }

  private fun activeInstaller(): ApkInstaller = installer ?: synchronized(installerLock) {
    installer ?: ApkInstaller(context) { status, message, code ->
      sendEvent("onInstallStatus", mapOf("status" to status, "message" to message, "code" to code))
    }.also { installer = it }
  }

  override fun definition() = ModuleDefinition {
    Name("M3m3Updater")

    Events("onDownloadProgress", "onInstallStatus")

    Function("getUpdateDir") { updateDir().absolutePath }

    /** -1 when the file does not exist. */
    Function("fileSize") { path: String ->
      val file = checked(path)
      if (file.isFile) file.length() else -1L
    }

    /** Removes the APK and its `.part` file. */
    Function("deleteUpdateFile") { path: String ->
      val file = checked(path)
      file.delete()
      File(file.path + ".part").delete()
      Unit
    }

    Function("canRequestPackageInstalls") {
      Build.VERSION.SDK_INT < Build.VERSION_CODES.O || context.packageManager.canRequestPackageInstalls()
    }

    Function("openInstallPermissionSettings") {
      val intent = Intent(Settings.ACTION_MANAGE_UNKNOWN_APP_SOURCES, Uri.parse("package:${context.packageName}"))
        .addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
      context.startActivity(intent)
      Unit
    }

    /** true = metered (typically mobile data), false = not metered, null = unknown. */
    Function("isMeteredNetwork") {
      try {
        (context.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager)?.isActiveNetworkMetered
      } catch (e: SecurityException) {
        null
      }
    }

    AsyncFunction("sha256") { path: String, promise: Promise ->
      thread(name = "m3m3-sha256") {
        try {
          promise.resolve(ApkInspector.sha256Hex(checked(path)))
        } catch (e: UpdaterException) {
          promise.reject(e)
        } catch (e: Throwable) {
          promise.reject("HASH_FAILED", e.message, e)
        }
      }
    }

    AsyncFunction("inspectApk") { path: String, promise: Promise ->
      thread(name = "m3m3-inspect") {
        try {
          val identity = ApkInspector.inspect(context, checked(path))
          promise.resolve(
            mapOf(
              "packageName" to identity.packageName,
              "versionCode" to identity.versionCode,
              "signerSha256" to identity.signerSha256,
              "matchesInstalled" to identity.matchesInstalled,
              "installedVersionCode" to identity.installedVersionCode,
            ),
          )
        } catch (e: UpdaterException) {
          promise.reject(e)
        } catch (e: Throwable) {
          promise.reject("INSPECT_FAILED", e.message, e)
        }
      }
    }

    /** Resumes from `<destPath>.part` when it exists. Progress is reported through `onDownloadProgress`. */
    AsyncFunction("startDownload") { url: String, destPath: String, bearerToken: String, expectedSize: Long, promise: Promise ->
      val target: File? = try {
        checked(destPath).also { downloader.begin() } // begin() before the thread: a later cancel is never lost
      } catch (e: Throwable) {
        if (e is UpdaterException) promise.reject(e) else promise.reject("DOWNLOAD_FAILED", e.message, e)
        null
      }
      if (target != null) {
        thread(name = "m3m3-download") {
          try {
            val size = downloader.download(url, target, bearerToken, expectedSize) { done, total ->
              sendEvent("onDownloadProgress", mapOf("downloaded" to done, "total" to total))
            }
            promise.resolve(size)
          } catch (e: UpdaterException) {
            promise.reject(e)
          } catch (e: Throwable) {
            promise.reject("DOWNLOAD_FAILED", e.message, e)
          }
        }
      }
    }

    Function("cancelDownload") {
      downloader.cancel()
      Unit
    }

    /** Resolves when the install session is committed; the outcome arrives as `onInstallStatus` events. */
    AsyncFunction("install") { path: String, sha256: String, size: Long, promise: Promise ->
      thread(name = "m3m3-install") {
        try {
          val file = checked(path)
          activeInstaller().install(file, sha256, size)
          promise.resolve()
        } catch (e: UpdaterException) {
          promise.reject(e)
        } catch (e: Throwable) {
          promise.reject("INSTALL_FAILED", e.message, e)
        }
      }
    }

    /** Timeout / user retry: abandon the live session and drop the receiver. */
    Function("releaseInstall") {
      installer?.cancelSession()
      Unit
    }

    /** Shows the system confirmation again; false when there is none. */
    Function("reopenConfirmation") { installer?.reopenConfirmation() ?: false }

    OnActivityEntersForeground {
      installer?.onForeground()
    }

    OnDestroy {
      downloader.cancel()
      installer?.cancelSession()
      installer = null
    }
  }
}
