package expo.modules.m3m3updater

import android.content.Context
import android.content.pm.PackageInfo
import android.content.pm.PackageManager
import android.content.pm.Signature
import android.os.Build
import java.io.File
import java.security.MessageDigest

/** What the APK file claims to be, compared with the app that is running now. */
internal data class ApkIdentity(
  val packageName: String,
  val versionCode: Long,
  /** SHA-256 (lowercase hex) of each current signing certificate of the APK, sorted. */
  val signerSha256: List<String>,
  /** Same package name AND the same set of signing certificates as the installed app. */
  val matchesInstalled: Boolean,
  val installedVersionCode: Long,
)

internal object ApkInspector {
  fun sha256Hex(file: File): String {
    val digest = MessageDigest.getInstance("SHA-256")
    file.inputStream().use { input ->
      val buffer = ByteArray(64 * 1024)
      while (true) {
        val read = input.read(buffer)
        if (read < 0) break
        digest.update(buffer, 0, read)
      }
    }
    return digest.digest().toHex()
  }

  fun inspect(context: Context, file: File): ApkIdentity {
    val pm = context.packageManager
    val archive = archiveInfo(pm, file.path)
      ?: throw UpdaterException("APK_UNREADABLE", "Android could not parse the downloaded APK")
    val installed = try {
      installedInfo(pm, context.packageName)
    } catch (e: PackageManager.NameNotFoundException) {
      throw UpdaterException("APK_UNREADABLE", "Installed package not found", e)
    }
    val archiveSigners = signerDigests(archive)
    val installedSigners = signerDigests(installed)
    return ApkIdentity(
      packageName = archive.packageName ?: "",
      versionCode = versionCodeOf(archive),
      signerSha256 = archiveSigners,
      matchesInstalled = archive.packageName == context.packageName &&
        archiveSigners.isNotEmpty() && archiveSigners == installedSigners,
      installedVersionCode = versionCodeOf(installed),
    )
  }

  @Suppress("DEPRECATION")
  private fun signingFlag(): Int =
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) PackageManager.GET_SIGNING_CERTIFICATES
    else PackageManager.GET_SIGNATURES

  @Suppress("DEPRECATION")
  private fun archiveInfo(pm: PackageManager, path: String): PackageInfo? =
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
      pm.getPackageArchiveInfo(path, PackageManager.PackageInfoFlags.of(signingFlag().toLong()))
    } else {
      pm.getPackageArchiveInfo(path, signingFlag())
    }

  @Suppress("DEPRECATION")
  private fun installedInfo(pm: PackageManager, packageName: String): PackageInfo =
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
      pm.getPackageInfo(packageName, PackageManager.PackageInfoFlags.of(signingFlag().toLong()))
    } else {
      pm.getPackageInfo(packageName, signingFlag())
    }

  @Suppress("DEPRECATION")
  private fun versionCodeOf(info: PackageInfo): Long =
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) info.longVersionCode
    else info.versionCode.toLong()

  /** Current signer certificates only (not the rotation history), as sorted SHA-256 hex strings. */
  @Suppress("DEPRECATION")
  private fun signerDigests(info: PackageInfo): List<String> {
    val signatures: Array<Signature>? =
      if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
        val signing = info.signingInfo
        when {
          signing == null -> null
          signing.hasMultipleSigners() -> signing.apkContentsSigners
          else -> signing.signingCertificateHistory?.lastOrNull()?.let { arrayOf(it) }
        }
      } else {
        info.signatures
      }
    return (signatures ?: emptyArray()).map { sha256Of(it.toByteArray()) }.sorted()
  }

  private fun sha256Of(bytes: ByteArray): String = MessageDigest.getInstance("SHA-256").digest(bytes).toHex()
}

internal fun ByteArray.toHex(): String = joinToString("") { "%02x".format(it) }
