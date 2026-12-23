# Install and run M3M3 Trencher

[Español](START.es.md) · [Overview](README.md) · [Technical reference](INSTALL.md)

The demo uses test data and needs no wallet, provider keys or campaigns. The dashboard and Android API are independent processes. Setup prepares Python and SQLite. Build the Android client separately.

## 1. Prepare the computer

Use 64-bit Python 3.12, Git and PowerShell 7 on Windows or Bash on Linux. You need access to Python packages. Cloning is the recommended route.

```sh
git clone https://github.com/m3m3cryptos/M3M3-TRENCHER.git
cd M3M3-TRENCHER
```

If you downloaded the ZIP instead, extract it into a new empty folder, outside any other repository, and enter the folder containing pyproject.toml. The demo works as is. Campaigns record the exact code revision they ran, so they need a Git commit. Create a local one **before** installing or adding keys. The first command must fail with "not a git repository". If it prints a path, move the folder elsewhere. Review the file list before committing.

This commit identifies your copy, not the original release, so note the release version and the SHA-256 of the ZIP next to your results. Before each campaign `git status --short` should print nothing. Commit your own changes so each run points at the code it used.

```sh
git rev-parse --show-toplevel
git init
git add -A
git status --short
git -c user.name=local -c user.email=local@example.invalid commit -m "Local copy of release ZIP"
```

### Windows · PowerShell

```powershell
.\install.ps1
.\.venv\Scripts\Activate.ps1
```

### Linux · Bash

```bash
chmod +x install.sh
./install.sh
source .venv/bin/activate
```

If Python 3.12 is missing the installer tries the system package manager where supported. To avoid system changes, provide Python 3.12 with venv and pip first. For pytest use `./install.ps1 -Dev` or `./install.sh --dev`. HTTPS tests require OpenSSL 3.

**In every new terminal**, start at the repository root and repeat the activation line. Alternatively replace `python` with `.\.venv\Scripts\python.exe` or `./.venv/bin/python` without activating the environment.

## 2. Verify setup

```sh
python -m pip check
python -m m3m3.install_preflight
python scripts/check_install.py
```

Look for PASS in preflight and two PASS lines in the local check. The check uses temporary loopback ports and a disposable account to test the dashboard, login, authenticated reads and logout. Setup preserves .env and validates data/trenches.db. Do not delete an existing database to resolve an error.

## 3. Dashboard · terminal A

```sh
python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765
```

Open [the dashboard](http://127.0.0.1:8765/) and check [status](http://127.0.0.1:8765/api/v1/status). Leave it running. The dashboard has no login and supports local settings. Keep it on 127.0.0.1.

## 4. Android API · terminal B

Create the user once. Enter a unique password of 12 to 256 characters twice at the prompts. Keep the local state in `config/local/mobile_api/` private.

```sh
python -m m3m3.mobile_api.cli user add demo
python -m m3m3.mobile_api.cli user list
python -m m3m3.mobile_api.cli serve --mode fixture --host 127.0.0.1 --port 8766
```

Open [API capabilities](http://127.0.0.1:8766/api/v1/capabilities) on the PC. Expect JSON. On port 8766, /api/v1/runs requires authentication and returns 401 without a session. The app signs in via /api/v1/auth/login.

## 5. Connect Android over USB · terminal C

If the app is installed, skip to USB forwarding. To build, use Node.js 22.13+ on the 22 line, npm, JDK 17 and Android Studio with SDK and Platform Tools. Configure ANDROID_HOME and add adb to PATH. Connect an arm64 device with USB debugging and authorize your PC. Use a development build for the native modules.

```sh
adb devices
cd apps/mobile
npm ci
npm run typecheck
npm run android
```

Leave Metro running when Expo starts it. In another PC terminal, with a single authorized device connected, set up USB forwarding.

```sh
adb reverse tcp:8766 tcp:8766
adb reverse --list
```

In the app enter **127.0.0.1:8766** as Server, without http:// or a path. Turn SSL off only for this local USB test. Sign in as **demo** with your password. Forwarding connects the device to the PC without exposing a network listener. If Metro uses port 8081 and cannot connect, try `adb reverse tcp:8081 tcp:8081`.

For a private network, go back to terminal B, in the **repository root** (not apps/mobile), with the environment active. Stop the test server with Ctrl+C. Users live in `config/local/mobile_api/` under the folder where you run the command, so from another folder your user would not exist. Use a specific server address and TLS with a matching certificate trusted by Android. Keep the certificate key outside the repository. Replace the sample values. In the app enter the name covered by the certificate and turn SSL on. Restrict firewall access. Keep the dashboard private and do not forward internet ports.

```sh
python -m m3m3.mobile_api.cli serve --mode fixture --host 192.0.2.10 --port 8766 --tls-cert server.crt --tls-key server.key
```

## 6. Read existing campaigns

Stop each demo with Ctrl+C. Replace RUN_ID with an existing run in this root. Run each line in its own terminal. Omit --run-id to use default selection. A fresh clone contains no private runs. These commands do not start a campaign.

```sh
python -m m3m3.dashboard.server --mode real --repository-root . --run-id RUN_ID --host 127.0.0.1 --port 8765
python -m m3m3.mobile_api.cli serve --mode real --repository-root . --run-id RUN_ID --host 127.0.0.1 --port 8766
```

## 7. Administration and troubleshooting

Inspect the available commands. Change the password only when needed. This revokes the user’s sessions.

```sh
python -m m3m3.mobile_api.cli --help
python -m m3m3.mobile_api.cli sessions list
python -m m3m3.campaign.prospective_calibration_campaign_v1 --help
```

To change the password run `python -m m3m3.mobile_api.cli user passwd demo`. Stop servers and Metro with Ctrl+C. Remove forwarding with `adb reverse --remove tcp:8766` and turn off USB debugging when finished.

- **Missing module**. Check `python -m pip --version` and the .venv path.
- **No packages found**. Check index access and Python version. Use a short Windows path.
- **Port busy**. Change --port and update the browser URL, client and tunnel.
- **Empty data**. Check each server mode and run location.
- **Android**. See [build details](apps/mobile/README.md) and [signing and distribution](apps/mobile/RELEASE.md).

## 8. Optional Solana observation example

This block **contacts external providers and writes local evidence**. Check [configuration](INSTALL.md#local-configuration), provider quotas and disk space first. Skip it for the demo. Use a fresh ID for each campaign and reuse that ID for its management commands. This example runs for one hour plus finalization time, with GMGN disabled.

```sh
python -m m3m3.campaign.prospective_calibration_campaign_v1 start --campaign-id sample-sol-001 --chains solana --duration-seconds 3600 --checkpoint-interval 900 --gmgn-mode disabled --foreground
```

Check status in a separate terminal. Only run the last command if you need to stop early.

```sh
python -m m3m3.campaign.prospective_calibration_campaign_v1 status --campaign-id sample-sol-001
```

```sh
python -m m3m3.campaign.prospective_calibration_campaign_v1 stop --campaign-id sample-sol-001
```
