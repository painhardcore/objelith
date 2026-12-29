#!/bin/sh
set -eu

if command -v systemd-sysusers >/dev/null 2>&1; then
  systemd-sysusers /usr/lib/sysusers.d/objelith.conf >/dev/null 2>&1 || true
elif ! id -u objelith >/dev/null 2>&1; then
  if command -v useradd >/dev/null 2>&1; then
    useradd --system --home-dir /var/lib/objelith --shell /usr/sbin/nologin \
      --comment "objelith object storage" objelith 2>/dev/null || true
  fi
fi

if command -v systemd-tmpfiles >/dev/null 2>&1; then
  systemd-tmpfiles --create /usr/lib/tmpfiles.d/objelith.conf >/dev/null 2>&1 || true
else
  mkdir -p /var/lib/objelith
  chown objelith:objelith /var/lib/objelith 2>/dev/null || true
  chmod 0750 /var/lib/objelith 2>/dev/null || true
fi

if [ -f /etc/default/objelith ]; then
  chown root:objelith /etc/default/objelith 2>/dev/null || true
  chmod 0640 /etc/default/objelith 2>/dev/null || true
fi

active=0
if [ -d /run/systemd/system ] && command -v systemctl >/dev/null 2>&1; then
  systemctl daemon-reload >/dev/null 2>&1 || true
  if systemctl is-active --quiet objelith.service; then
    active=1
    systemctl try-restart objelith.service >/dev/null 2>&1 || true
  fi
fi

configured=0
if [ -f /etc/default/objelith ] && grep -Eq '^[[:space:]]*OBJELITH_SECRET_KEY(_FILE)?=' /etc/default/objelith; then
  configured=1
fi

if [ "$active" = 0 ] && [ "$configured" = 0 ]; then
  cat <<'EOF'
objelith installed. To finish setup:
  1. Edit /etc/default/objelith and set OBJELITH_SECRET_KEY (and OBJELITH_DISKS if using other mounts).
  2. Enable and start the service: sudo systemctl enable --now objelith
EOF
fi
