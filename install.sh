#!/usr/bin/env sh
set -eu

DEV=0
if [ "${1:-}" = "--dev" ]; then
    DEV=1
elif [ "$#" -gt 0 ]; then
    echo "usage: ./install.sh [--dev]" >&2
    exit 2
fi

if [ "$(uname -s)" != "Linux" ]; then
    echo "install.sh supports Linux only. On Windows run .\\install.ps1." >&2
    exit 2
fi

REPO_ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$REPO_ROOT"

is_python312() {
    "$1" -c 'import sys; raise SystemExit(0 if sys.version_info[:2] == (3, 12) else 1)' >/dev/null 2>&1
}

find_python312() {
    for candidate in python3.12 python3 python; do
        if command -v "$candidate" >/dev/null 2>&1 && is_python312 "$candidate"; then
            command -v "$candidate"
            return 0
        fi
    done
    return 1
}

as_root() {
    if [ "$(id -u)" -eq 0 ]; then
        "$@"
    elif command -v sudo >/dev/null 2>&1; then
        sudo "$@"
    else
        echo "Python 3.12 installation needs root privileges; install it manually and rerun." >&2
        return 1
    fi
}

install_python312() {
    if [ ! -r /etc/os-release ]; then
        echo "Unsupported Linux distribution. Install Python 3.12 plus its venv module with your distribution package manager, then rerun." >&2
        return 1
    fi
    # shellcheck disable=SC1091
    . /etc/os-release
    case "${ID:-}" in
        ubuntu|debian)
            command -v apt-get >/dev/null 2>&1 || return 1
            as_root apt-get update
            if ! apt-cache show python3.12 >/dev/null 2>&1; then
                echo "This ${ID} release does not provide python3.12. Enable an official distribution repository that supplies Python 3.12, or install Python 3.12 manually; arbitrary binary installers are not used." >&2
                return 1
            fi
            as_root apt-get install -y python3.12 python3.12-venv
            ;;
        fedora|rhel|rocky|almalinux)
            command -v dnf >/dev/null 2>&1 || return 1
            if ! dnf -q list python3.12 >/dev/null 2>&1; then
                echo "This ${ID} release does not provide python3.12 in enabled repositories. Enable an official repository or install Python 3.12 manually." >&2
                return 1
            fi
            as_root dnf install -y python3.12
            ;;
        *)
            echo "Unsupported distribution '${ID:-unknown}'. Install Python 3.12 and its venv module using the official package manager, then rerun." >&2
            return 1
            ;;
    esac
}

PYTHON=$(find_python312 || true)
if [ -z "$PYTHON" ]; then
    echo "Python 3.12 not found; attempting supported system-package installation..."
    install_python312
    PYTHON=$(find_python312 || true)
fi
if [ -z "$PYTHON" ]; then
    echo "Python 3.12 is required and was not detected. No unsupported interpreter will be used." >&2
    exit 2
fi

PYTHON_VERSION=$($PYTHON -c 'import platform; print(platform.python_version())')
echo "Selected Python: $PYTHON"
echo "Python version: $PYTHON_VERSION"

VENV_PYTHON="$REPO_ROOT/.venv/bin/python"
if [ ! -x "$VENV_PYTHON" ]; then
    "$PYTHON" -m venv "$REPO_ROOT/.venv"
fi
if ! is_python312 "$VENV_PYTHON"; then
    echo "Existing .venv is not Python 3.12. Preserve/remove it explicitly, then rerun; it will not be replaced silently." >&2
    exit 2
fi
echo "Virtual environment: $VENV_PYTHON ($($VENV_PYTHON -c 'import platform; print(platform.python_version())'))"

if [ "$DEV" -eq 1 ]; then
    "$VENV_PYTHON" -m pip install -e '.[test]'
else
    "$VENV_PYTHON" -m pip install -e .
fi

"$VENV_PYTHON" -m pip check

if [ ! -f "$REPO_ROOT/.env" ]; then
    cp "$REPO_ROOT/.env.example" "$REPO_ROOT/.env"
    echo "Created .env from .env.example; no secrets were generated."
else
    echo "Preserved existing .env."
fi

"$VENV_PYTHON" -m m3m3.bootstrap
"$VENV_PYTHON" -m m3m3.install_preflight

echo "Core installation complete. Optional Node/npm/gmgn-cli/Ollama absence does not fail core installation."
echo "Safe local start (fixture dashboard, no execution/signing):"
echo "./.venv/bin/python -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765"
echo "Mobile demo (separate terminal, use a unique test password):"
echo "./.venv/bin/python -m m3m3.mobile_api.cli user add demo"
echo "./.venv/bin/python -m m3m3.mobile_api.cli serve --mode fixture --host 127.0.0.1 --port 8766"
