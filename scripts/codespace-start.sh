#!/usr/bin/env bash
# Runs inside a GitHub Codespace when it starts (see .devcontainer/devcontainer.json).
# Opt-in: nothing runs unless the Codespaces secret OFORODO_AUTORUN is set to 1.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${OFORODO_AUTORUN:-0}" != "1" ]; then
  echo "[offorodo] autorun is off. Run manually with: offorodo-worker run"
  exit 0
fi

mkdir -p .worker-data
chmod 700 .worker-data
# Detached so the codespace finishes starting; output goes to a log, not a keepalive.
nohup offorodo-worker run >> .worker-data/run.log 2>&1 &
echo "[offorodo] worker started in the background (log: .worker-data/run.log)"
