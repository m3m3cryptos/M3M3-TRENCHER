import type { ConfigContext, ExpoConfig } from 'expo/config';

// Local-build only: no EAS, no Expo cloud services, no expo-updates, no analytics.
// Release builds (GitHub Actions, see RELEASE.md) inject M3M3_VERSION_NAME / M3M3_VERSION_CODE /
// M3M3_GIT_COMMIT. A local build without them is a development build (0.0.0-dev, code 1): it gets the
// separate dev package below, so it never replaces the release app nor matches its update feed.
const versionName = process.env.M3M3_VERSION_NAME ?? '0.0.0-dev';
const rawCode = process.env.M3M3_VERSION_CODE;
const versionCode = rawCode !== undefined && /^[1-9]\d{0,8}$/.test(rawCode) ? Number(rawCode) : 1;
if (rawCode !== undefined && versionCode === 1 && rawCode !== '1') {
  throw new Error(`Invalid M3M3_VERSION_CODE "${rawCode}"`);
}

// Manual (non-tag) builds are X.Y.Z-dev.N (the version being prepared, from package.json): they get their own package
// and name so they install next to the release app instead of replacing it. They never receive release updates.
const isDevBuild = /^\d+\.\d+\.\d+-dev\.\d+$/.test(versionName) || versionName === '0.0.0-dev';
export const ANDROID_PACKAGE = isDevBuild ? 'com.m3m3.trencher.dev' : 'com.m3m3.trencher';

export default ({ config }: ConfigContext): ExpoConfig => ({
  ...config,
  name: isDevBuild ? 'M3M3 DEV' : 'M3M3',
  slug: 'm3m3-trencher',
  scheme: 'm3m3',
  version: versionName,
  orientation: 'portrait',
  userInterfaceStyle: 'automatic',
  icon: './assets/icon.png',
  platforms: ['android'],
  updates: { enabled: false },
  experiments: { typedRoutes: true },
  android: {
    package: ANDROID_PACKAGE,
    versionCode,
    // Keep the Keystore-backed refresh token out of cloud/adb backups.
    allowBackup: false,
    adaptiveIcon: {
      foregroundImage: './assets/adaptive-icon.png',
      backgroundColor: '#06090d',
    },
    // INTERNET is implicit. REQUEST_INSTALL_PACKAGES is for the self-updater (modules/m3m3-updater); the module
    // itself adds ACCESS_NETWORK_STATE to tell Wi-Fi from metered data.
    // UPDATE_PACKAGES_WITHOUT_USER_ACTION (normal permission) is what lets USER_ACTION_NOT_REQUIRED take effect on API 31+.
    permissions: ['android.permission.REQUEST_INSTALL_PACKAGES', 'android.permission.UPDATE_PACKAGES_WITHOUT_USER_ACTION'],
    // Strip permissions Expo adds by default.
    blockedPermissions: [
      'android.permission.READ_EXTERNAL_STORAGE',
      'android.permission.WRITE_EXTERNAL_STORAGE',
      'android.permission.SYSTEM_ALERT_WINDOW',
      'android.permission.VIBRATE',
    ],
  },
  plugins: [
    'expo-router',
    'expo-secure-store',
    './plugins/withReleaseSigning',
    // arm64-v8a only (RELEASE.md): halves the native payload; devices must be arm64.
    './plugins/withArm64Only',
    [
      'expo-build-properties',
      {
        android: {
          // v1 talks plain
          // HTTP to the home backend by default, so cleartext must be permitted. When the
          // "Usar SSL (HTTPS)" switch is on the app uses https:// with the standard Android
          // trust store (no custom trust manager, no pinning).
          usesCleartextTraffic: true,
        },
      },
    ],
  ],
  extra: {
    gitCommit: process.env.M3M3_GIT_COMMIT ?? 'dev',
    versionCode,
    androidPackage: ANDROID_PACKAGE,
  },
});
