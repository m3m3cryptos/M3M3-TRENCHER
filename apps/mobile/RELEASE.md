# Android release (signed APK built by GitHub Actions)

Workflow: .github/workflows/android-release.yml
No Expo cloud, no EAS: the APK is built on a GitHub runner with Gradle and signed with **your** keystore.

| Trigger | Result |
|---|---|
| push of tag `android-vX.Y.Z` | tsc + eslint + jest, then two signed APKs (phone and emulator) and a GitHub Release with both and their `.sha256`. **Fails if any signing secret is missing** (never falls back to the debug key). |
| manual run (Actions -> Android release -> Run workflow) | same build for the chosen *target*, but only a workflow artifact (kept 14 days), no release. It never receives the signing secrets, so the file name ends in `-UNSIGNED-debugkey.apk` (debug key, do not distribute). |

**One ABI per APK.** Every release has two files, built and signed the same way:

| File | ABI | For |
|---|---|---|
| `m3m3-android-X.Y.Z.apk` | `arm64-v8a` | Phones (any 64-bit ARM phone; not 32-bit `armeabi-v7a`) and emulators on ARM computers |
| `m3m3-android-X.Y.Z-emulator.apk` | `x86_64` | Android emulators on Windows and Linux PCs |

Keeping them apart avoids shipping the emulator's native code to phones. After each build the workflow lists `lib/` inside the APK and fails if it holds
anything but its own ABI. It then installs the emulator APK on a clean Android 14 x86_64 emulator and checks that the connection screen appears
(`scripts/emulator-smoke.sh`; screenshot and logs in the `emulator-smoke` artifact). A release is published only if both builds and that check pass.
A manual run builds one or both, as chosen in *target*.

Publish only the phone file on your server: `publish-apk` and the in-app updater know no other. Update the app in an emulator by installing the new
`-emulator` file by hand. For a local emulator build, set `M3M3_ABIS=x86_64` before `expo prebuild`. How it is wired is in "How signing is wired" below.

Version rule: `android-vX.Y.Z` gives `versionName` X.Y.Z and `versionCode` = X*10000 + Y*100 + Z (so `android-v0.1.0` = 100, `android-v1.2.3` = 10203).
Each part must be 0-99 without leading zeros; anything else fails the build. The version being prepared is `apps/mobile/package.json` `version`:
manual builds are named `X.Y.Z-dev.N` from it (N = run number; `versionCode` = release code * 10000 + N, max N 9999) and install as a separate
app, **M3M3 DEV** (`com.m3m3.trencher.dev`), next to the release app. A tag build fails unless its `X.Y.Z` equals that `version`, so what was
tested as `X.Y.Z-dev.N` is what is released as `X.Y.Z`: bump `package.json` when starting the next version.
Tags are immutable in practice: never re-use a tag, bump the version instead (Android refuses to install a lower `versionCode`).

## 1. One-time: create the keystore

Run on your machine, in a folder **outside the repository** (JDK 17 provides `keytool`). Validity 10000 days is about 27 years:

```powershell
keytool -genkeypair -v -keystore m3m3-release.jks -alias m3m3 `
  -keyalg RSA -keysize 4096 -validity 10000
```

It prompts for a keystore password, a key password (can be the same) and a name/organisation (any values). Note the **alias** (`m3m3`).

## 2. Back it up (before anything else)

Keep a copy of `m3m3-release.jks` **and** both passwords and the alias **outside GitHub** (password manager plus an offline copy).
**If you lose the keystore or its passwords you can never publish an update that installs over the existing app**; you would have to uninstall
and reinstall under a new key. Never commit the keystore (`*.jks`/`*.keystore` are git-ignored) and never paste it or its passwords in issues or chats.

## 3. Create the protected environment and its secrets

Do this before pushing any `android-v*` tag. If the environment does not exist, GitHub creates it on the first run without protection.

1. **Settings -> Environments -> New environment**, named exactly `android-release`.
2. Turn on **Required reviewers** and add yourself. Every signed build then waits for your approval.
3. Under **Deployment branches and tags** choose *Selected branches and tags* and add the tag pattern `android-v*`.

Base64-encode the keystore in Windows PowerShell and copy it to the clipboard:

```powershell
[Convert]::ToBase64String([IO.File]::ReadAllBytes("C:\path\to\m3m3-release.jks")) | Set-Clipboard
```

In that environment, under **Environment secrets**, create the following. Do not create them as repository secrets, because any workflow could then read them:

| Secret | Value |
|---|---|
| `ANDROID_KEYSTORE_BASE64` | the clipboard content from above |
| `ANDROID_KEYSTORE_PASSWORD` | keystore password |
| `ANDROID_KEY_ALIAS` | `m3m3` (the alias you chose) |
| `ANDROID_KEY_PASSWORD` | key password |

The workflow decodes the keystore into the runner's temp folder (never into the repo), passes the passwords to Gradle only for the build step,
masks them in logs, and deletes the keystore at the end. Secrets are not available to forks or to pull requests.

## 4. Cut a release

From the commit you want to ship (already integrated and with green checks):

```powershell
git tag android-v0.2.1
git push origin android-v0.2.1
```

Watch Actions -> *Android release*. The log prints the signing certificate **SHA-256 fingerprint** and the APK SHA-256; the same values are in the
release notes. Note the certificate fingerprint once: it must be identical on every later release.

## 5. Verify and install

1. Download `m3m3-android-X.Y.Z.apk` and `m3m3-android-X.Y.Z.apk.sha256` from the release page.
2. On Windows PowerShell:

   ```powershell
   Get-FileHash .\m3m3-android-0.1.0.apk -Algorithm SHA256
   Get-Content .\m3m3-android-0.1.0.apk.sha256
   ```

   The two hashes must match (and match the release notes).
3. Optional, with the Android SDK: `apksigner verify --print-certs m3m3-android-0.1.0.apk` must show the fingerprint you noted in step 4.
4. Sideload: copy the APK to the phone (or open it from the browser download), allow "Install unknown apps" for that app when Android asks, and install.
   Updates install over the previous version as long as the key and package (`com.m3m3.trencher`) are the same and `versionCode` is higher.
   Ajustes shows the version, build number and commit.

## How signing is wired

`plugins/withReleaseSigning.js` (an Expo config plugin) patches the generated `android/app/build.gradle` during `expo prebuild`: it adds a `release`
signing config that reads `M3M3_UPLOAD_STORE_FILE`, `M3M3_UPLOAD_STORE_PASSWORD`, `M3M3_UPLOAD_KEY_ALIAS`, `M3M3_UPLOAD_KEY_PASSWORD` from the
environment (or Gradle properties) at build time and uses it for `buildTypes.release`. With `M3M3_REQUIRE_RELEASE_SIGNING=1` (set on tag builds) Gradle fails
if any value is missing. No secret is ever written to a file. `android/` is generated and git-ignored; do not commit it.

`plugins/withArm64Only.js` (an Expo config plugin) does two things to the generated project, so local and CI builds agree and editing the workflow cannot silently
mix ABIs: for a phone build (the default) it sets `reactNativeArchitectures=arm64-v8a` in `android/gradle.properties` (React Native, Hermes, Reanimated, Worklets, Skia and the
Expo modules then compile for that ABI only; `-PreactNativeArchitectures=...` on the Gradle command line would still override it) and adds
`ndk { abiFilters 'arm64-v8a' }` to the app's `defaultConfig`, which also drops the prebuilt libraries of other ABIs that third-party AARs ship. A plugin was chosen over a
workflow-only `-P` flag because it covers local builds too and keeps a single source of truth; the post-build APK check is what proves the result.
`M3M3_ABIS` replaces that ABI in both places; the workflow sets it to `x86_64` for the emulator APK.

Local test of the version logic: `node scripts/version-from-tag.js --tag android-v1.2.3`.

## Updating the app from the app (v0.2.0 onwards)

From v0.2.0 the app updates itself from your own M3M3 server; no store, no third party.

1. Cut the release as usual (section 4). Take the APK from the GitHub Release (or the workflow artifact) and publish it on the server with
   `publish-apk` (it refuses an APK whose signing certificate differs from the pinned fingerprint). Mark it mandatory only for changes that are
   incompatible with the API.
2. The app asks the server for a newer version after login or session restore, and when it returns to the foreground if the last check is older than 6 h.
   An optional update shows a dismissible banner and a card in Ajustes; a mandatory one (flag, or installed `versionCode` below `minimum_version_code`)
   blocks the app with an "Actualizar" screen.
3. The download works on Wi-Fi and on mobile data (the card warns about the size on a metered network), resumes after interruptions, and is verified
   (size, SHA-256, package name, signing certificate) before Android is asked to install it. A mismatch deletes the file and nothing is installed.

**v0.2.0 is the last manual install.** v0.1.0 has no updater, so install v0.2.0 by sideloading (section 5). Every later release can be installed from inside the app.

**One-time permission.** The first time you tap "Descargar e instalar", Android needs "Install unknown apps" enabled for M3M3 (Ajustes > Apps > M3M3 >
Install unknown apps, or the screen the app opens for you). The app opens that screen once; enable "Allow from this source", go back and tap again.

**Silent updates.** The first self-update always shows Android's install confirmation (the app is not yet the installer of record). From the second
self-update on, a silent update is attempted on Android 12 (API 31) and later (`USER_ACTION_NOT_REQUIRED` with the `UPDATE_PACKAGES_WITHOUT_USER_ACTION` permission); whether the system honours it is device and Android-version dependent.
When the system still asks, the app opens the confirmation for you.

Troubleshooting: the file is kept in the app cache while a download is interrupted and reused on retry; "Cancelar descarga" keeps it too. Uninstalling the
app or clearing its cache removes it. If a download is rejected as "no coincide con su huella SHA-256", re-publish the APK on the server.

**Signing-key rotation is not supported.** The updater requires the new APK to have exactly the same signing certificate(s) as the installed app, and the
server pins the same fingerprint. If you ever rotate the key, the in-app update fails closed (identity mismatch, nothing installed); users must uninstall and
install the new APK by hand. Keep the keystore backed up (section 2).
