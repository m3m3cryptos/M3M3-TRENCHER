// Expo config plugin: wires a release signingConfig into the generated android/app/build.gradle.
// Nothing secret is written to the generated file: values are read at Gradle time from the
// environment (or -P / gradle.properties) using these names:
//   M3M3_UPLOAD_STORE_FILE, M3M3_UPLOAD_STORE_PASSWORD, M3M3_UPLOAD_KEY_ALIAS, M3M3_UPLOAD_KEY_PASSWORD
// If all four are present the release build type is signed with them. If none is present the
// build falls back to the debug key (local/manual builds), unless M3M3_REQUIRE_RELEASE_SIGNING=1,
// in which case Gradle fails closed.
const { withAppBuildGradle } = require('expo/config-plugins');

const MARKER = 'M3M3_RELEASE_SIGNING';

const HELPER = `// ${MARKER}: injected by plugins/withReleaseSigning.js
def m3m3Prop = { String name -> System.getenv(name) ?: (findProperty(name) ?: null) }
def m3m3Keys = ['M3M3_UPLOAD_STORE_FILE', 'M3M3_UPLOAD_STORE_PASSWORD', 'M3M3_UPLOAD_KEY_ALIAS', 'M3M3_UPLOAD_KEY_PASSWORD']
def m3m3Missing = m3m3Keys.findAll { !m3m3Prop(it) }
def m3m3RequireSigning = (System.getenv('M3M3_REQUIRE_RELEASE_SIGNING') == '1')
if (m3m3RequireSigning && !m3m3Missing.isEmpty()) {
    throw new GradleException("Release signing is required but these settings are missing: \${m3m3Missing.join(', ')}")
}
def m3m3HasReleaseKey = m3m3Missing.isEmpty()
if (m3m3HasReleaseKey && !new File(m3m3Prop('M3M3_UPLOAD_STORE_FILE')).isFile()) {
    throw new GradleException('M3M3_UPLOAD_STORE_FILE does not point to an existing file')
}

`;

const SIGNING_BLOCK = `        if (m3m3HasReleaseKey) {
            release {
                storeFile file(m3m3Prop('M3M3_UPLOAD_STORE_FILE'))
                storePassword m3m3Prop('M3M3_UPLOAD_STORE_PASSWORD')
                keyAlias m3m3Prop('M3M3_UPLOAD_KEY_ALIAS')
                keyPassword m3m3Prop('M3M3_UPLOAD_KEY_PASSWORD')
            }
        }
`;

function applyReleaseSigning(contents) {
  if (contents.includes(MARKER)) return contents; // idempotent

  // 1) helper before the `android {` block.
  const androidRe = /^android \{/m;
  if (!androidRe.test(contents)) throw new Error('withReleaseSigning: `android {` block not found');
  let out = contents.replace(androidRe, (m) => HELPER + m);

  // 2) release signingConfig appended inside `signingConfigs { ... }`.
  const scRe = /(signingConfigs \{[\s\S]*?\n {8}debug \{[\s\S]*?\n {8}\}\n)/;
  if (!scRe.test(out)) throw new Error('withReleaseSigning: signingConfigs.debug block not found');
  out = out.replace(scRe, (m) => m + SIGNING_BLOCK);

  // 3) release build type uses the release key when available.
  const relRe = /(buildTypes \{[\s\S]*?\n {8}release \{[\s\S]*?)signingConfig signingConfigs\.debug/;
  if (!relRe.test(out)) throw new Error('withReleaseSigning: buildTypes.release signingConfig not found');
  out = out.replace(
    relRe,
    (_m, head) => `${head}signingConfig m3m3HasReleaseKey ? signingConfigs.release : signingConfigs.debug`,
  );
  return out;
}

module.exports = function withReleaseSigning(config) {
  return withAppBuildGradle(config, (cfg) => {
    cfg.modResults.contents = applyReleaseSigning(cfg.modResults.contents);
    return cfg;
  });
};
module.exports.applyReleaseSigning = applyReleaseSigning;
