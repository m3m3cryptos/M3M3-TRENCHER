#!/usr/bin/env node
// Derives the Android versionName / versionCode for a build.
//   tag build:    node scripts/version-from-tag.js --tag android-v1.2.3   -> 1.2.3 / 10203
//                 (fails unless package.json "version" is 1.2.3: the version under test is the one released)
//   manual build: node scripts/version-from-tag.js --dev <run_number>     -> <package.json version>-dev.<run> /
//                 code * 10000 + min(run, 9999), for the separate dev package (com.m3m3.trencher.dev)
// Output (stdout): M3M3_VERSION_NAME=... and M3M3_VERSION_CODE=... (append to $GITHUB_ENV).
'use strict';

const TAG_RE = /^android-v(\d+)\.(\d+)\.(\d+)$/;
const MAX_PART = 99;
const DEV_CODE_CAP = 9999;
const ANDROID_MAX_VERSION_CODE = 2100000000;

/** The version being prepared: apps/mobile/package.json "version", in X.Y.Z form. */
function packageVersion(pkg = require('../package.json')) {
  return fromTag(`android-v${pkg.version}`);
}

function fromTag(tag) {
  const m = TAG_RE.exec(String(tag));
  if (!m) throw new Error(`Invalid tag "${tag}": expected android-vX.Y.Z (digits only, no leading "v" prefix variants)`);
  const [major, minor, patch] = [m[1], m[2], m[3]];
  for (const [name, text] of [['major', major], ['minor', minor], ['patch', patch]]) {
    if (text.length > 1 && text.startsWith('0')) throw new Error(`Invalid ${name} "${text}": leading zeros are not semver`);
    if (Number(text) > MAX_PART) throw new Error(`Invalid ${name} "${text}": each part must be <= ${MAX_PART}`);
  }
  const x = Number(major);
  const y = Number(minor);
  const z = Number(patch);
  return { versionName: `${x}.${y}.${z}`, versionCode: x * 10000 + y * 100 + z };
}

function fromDev(runNumber, target = packageVersion()) {
  const n = Number(runNumber);
  if (!Number.isInteger(n) || n < 1) throw new Error(`Invalid run number "${runNumber}"`);
  const versionCode = target.versionCode * 10000 + Math.min(n, DEV_CODE_CAP);
  if (versionCode > ANDROID_MAX_VERSION_CODE) throw new Error(`Dev versionCode ${versionCode} exceeds Android's limit`);
  return { versionName: `${target.versionName}-dev.${n}`, versionCode };
}

/** A tag build must release exactly the version the dev builds carried (package.json). */
function fromReleaseTag(tag, target = packageVersion()) {
  const release = fromTag(tag);
  if (release.versionName !== target.versionName) {
    throw new Error(`Tag ${tag} does not match apps/mobile/package.json version ${target.versionName}: bump package.json first`);
  }
  return release;
}

/** Dev builds are named X.Y.Z-dev.N and use their own Android package. */
function isDevVersionName(name) {
  return /^\d+\.\d+\.\d+-dev\.\d+$/.test(String(name));
}

function format({ versionName, versionCode }) {
  return `M3M3_VERSION_NAME=${versionName}\nM3M3_VERSION_CODE=${versionCode}\n`;
}

function main(argv) {
  const i = argv.indexOf('--tag');
  const j = argv.indexOf('--dev');
  if (i >= 0 && j >= 0) throw new Error('Use either --tag or --dev');
  if (i >= 0) return format(fromReleaseTag(argv[i + 1]));
  if (j >= 0) return format(fromDev(argv[j + 1]));
  throw new Error('Usage: version-from-tag.js --tag android-vX.Y.Z | --dev <run_number>');
}

module.exports = { fromTag, fromDev, fromReleaseTag, isDevVersionName, packageVersion, format };

if (require.main === module) {
  try {
    process.stdout.write(main(process.argv.slice(2)));
  } catch (e) {
    process.stderr.write(`${e.message}\n`);
    process.exit(1);
  }
}
