#!/usr/bin/env bash
# Install an x86_64 APK on a clean emulator and prove that the app opens.
#   ANDROID_HOME=... bash scripts/emulator-smoke.sh <file.apk> <output-dir>
# Needs KVM. The AOSP image has no ARM translation, so an arm64-only APK fails to install here.
set -euo pipefail

apk="$1"
out="$2"
image='system-images;android-34;default;x86_64'
avd=m3m3-smoke
expected='Servidor' # field label of the connection screen (src/i18n/es.ts)
mkdir -p "$out"

tools="$ANDROID_HOME/cmdline-tools/latest/bin"
adb="$ANDROID_HOME/platform-tools/adb"
aapt2="$(ls -1d "$ANDROID_HOME"/build-tools/* | sort -V | tail -n 1)/aapt2"
export ANDROID_AVD_HOME="${RUNNER_TEMP:-/tmp}/avd"
mkdir -p "$ANDROID_AVD_HOME"

fail() { echo "::error::$*"; exit 1; }

package="$("$aapt2" dump badging "$apk" | sed -n "s/^package: name='\([^']*\)'.*/\1/p")"
test -n "$package" || fail 'No package name in the APK'

(yes || true) | "$tools/sdkmanager" --licenses > /dev/null
"$tools/sdkmanager" --install platform-tools emulator "$image" > /dev/null
echo no | "$tools/avdmanager" create avd --force --name "$avd" --package "$image" --device pixel_6 > /dev/null

"$ANDROID_HOME/emulator/emulator" -avd "$avd" -no-window -no-audio -no-boot-anim -no-snapshot \
  -gpu swiftshader_indirect -memory 3072 > "$out/emulator.log" 2>&1 &
emulator=$!
finish() {
  "$adb" logcat -d > "$out/logcat.txt" 2>/dev/null || true
  "$adb" exec-out screencap -p > "$out/screen.png" 2>/dev/null || true
  "$adb" emu kill > /dev/null 2>&1 || kill "$emulator" 2>/dev/null || true
}
trap finish EXIT

timeout 300 "$adb" wait-for-device || fail 'The emulator did not start'
deadline=$((SECONDS + 300))
until [ "$("$adb" shell getprop sys.boot_completed 2>/dev/null | tr -d '\r')" = 1 ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail 'The emulator did not finish booting'
  sleep 3
done
"$adb" shell input keyevent 82

"$adb" install "$apk" || fail 'Android refused to install the APK'
abi="$("$adb" shell dumpsys package "$package" | sed -n 's/.*primaryCpuAbi=//p' | head -n 1 | tr -d '\r')"
[ "$abi" = x86_64 ] || fail "Installed for $abi, not x86_64"

"$adb" logcat -c
activity="$("$adb" shell cmd package resolve-activity --brief "$package" | tail -n 1 | tr -d '\r')"
"$adb" shell am start -W -n "$activity"

deadline=$((SECONDS + 120))
until "$adb" shell uiautomator dump /sdcard/ui.xml > /dev/null 2>&1 \
    && "$adb" shell cat /sdcard/ui.xml > "$out/ui.xml" && grep -q "$expected" "$out/ui.xml"; do
  [ -n "$("$adb" shell pidof "$package" || true)" ] || fail 'The app closed on its own'
  [ "$SECONDS" -lt "$deadline" ] || fail "The connection screen did not appear (no \"$expected\")"
  sleep 3
done

sleep 10 # a late native crash would show up here
[ -n "$("$adb" shell pidof "$package" || true)" ] || fail 'The app closed after opening'
if "$adb" logcat -b crash -d | grep -q "$package"; then fail 'Crash recorded while opening the app'; fi
echo "OK: $package opened its connection screen on Android 14 x86_64"
