#!/bin/sh
set -eu

# On RPM upgrades ($1 == 1), leave the service running so postinstall can restart it.
if [ "${1:-}" = "1" ] || [ "${1:-}" = "upgrade" ]; then
  exit 0
fi

if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
  systemctl stop objelith.service >/dev/null 2>&1 || true
  systemctl disable objelith.service >/dev/null 2>&1 || true
fi
