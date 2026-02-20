#!/usr/bin/env bash
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
  echo "Run as root (sudo)." >&2
  exit 1
fi

BIN_SRC="${1:-./agent-orchestrator}"
INSTALL_DIR="/opt/ao"
BIN_DST="${INSTALL_DIR}/agent-orchestrator"
UNIT_SRC="$(dirname "$0")/ao-server.service"
UNIT_DST="/etc/systemd/system/ao-server.service"
ENV_DST="/etc/ao/ao-server.env"

if [[ ! -f "${BIN_SRC}" ]]; then
  echo "Binary not found at ${BIN_SRC}. Build it first: go build -o agent-orchestrator ./cmd/server" >&2
  exit 1
fi

mkdir -p "${INSTALL_DIR}" /etc/ao /opt/ao/data
install -m 0755 "${BIN_SRC}" "${BIN_DST}"
install -m 0644 "${UNIT_SRC}" "${UNIT_DST}"

if [[ ! -f "${ENV_DST}" ]]; then
  install -m 0640 "$(dirname "$0")/ao-server.env.example" "${ENV_DST}"
  echo "Created ${ENV_DST}. Edit API_KEY and other settings before starting."
fi

systemctl daemon-reload
systemctl enable ao-server
echo "Installed. Start with: systemctl start ao-server"
echo "Check status with: systemctl status ao-server"

