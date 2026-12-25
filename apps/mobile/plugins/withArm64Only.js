// Expo config plugin: build the Android app for arm64-v8a only (owner decision, v0.2.1).
//
// Two things are written into the generated android/ project, so local and CI builds behave the same and a later edit of
// the workflow cannot silently bring the other ABIs back:
//   1) gradle.properties: reactNativeArchitectures=arm64-v8a  (React Native, Hermes, Reanimated, Worklets, Skia and the
//      Expo modules compile their native code for that ABI only; the Gradle `-PreactNativeArchitectures=...` flag still overrides it);
//   2) app/build.gradle: defaultConfig { ndk { abiFilters 'arm64-v8a' } }  (also drops the prebuilt .so files of other ABIs that
//      third-party AARs ship, e.g. Fresco, so the APK holds lib/arm64-v8a only).
// For an emulator build set M3M3_ABIS (e.g. "x86_64", or several separated by commas) when running `expo prebuild`.
// The release workflow builds the emulator APK that way, and fails if either APK holds any other ABI (see RELEASE.md).
const { withAppBuildGradle, withGradleProperties } = require('expo/config-plugins');

const MARKER = 'M3M3_ARM64_ONLY';
const DEFAULT_ABIS = 'arm64-v8a';
const VALID = /^(arm64-v8a|armeabi-v7a|x86|x86_64)(,(arm64-v8a|armeabi-v7a|x86|x86_64))*$/;

function resolveAbis(env = process.env) {
  const raw = (env.M3M3_ABIS ?? DEFAULT_ABIS).trim();
  if (!VALID.test(raw)) throw new Error(`withArm64Only: invalid M3M3_ABIS "${raw}"`);
  return raw;
}

function applyArm64Only(contents, abis = DEFAULT_ABIS) {
  if (contents.includes(MARKER)) return contents; // idempotent
  const re = /^(\s*)defaultConfig \{\n/m;
  if (!re.test(contents)) throw new Error('withArm64Only: `defaultConfig {` block not found');
  const filters = abis.split(',').map((abi) => `'${abi}'`).join(', ');
  return contents.replace(
    re,
    (m, indent) => `${m}${indent}    // ${MARKER}: injected by plugins/withArm64Only.js\n${indent}    ndk {\n${indent}        abiFilters ${filters}\n${indent}    }\n`,
  );
}

function applyArchitecturesProperty(properties, abis = DEFAULT_ABIS) {
  const rest = properties.filter((item) => !(item.type === 'property' && item.key === 'reactNativeArchitectures'));
  return [...rest, { type: 'property', key: 'reactNativeArchitectures', value: abis }];
}

module.exports = function withArm64Only(config) {
  const abis = resolveAbis();
  config = withGradleProperties(config, (cfg) => {
    cfg.modResults = applyArchitecturesProperty(cfg.modResults, abis);
    return cfg;
  });
  return withAppBuildGradle(config, (cfg) => {
    cfg.modResults.contents = applyArm64Only(cfg.modResults.contents, abis);
    return cfg;
  });
};
module.exports.applyArm64Only = applyArm64Only;
module.exports.applyArchitecturesProperty = applyArchitecturesProperty;
module.exports.resolveAbis = resolveAbis;
