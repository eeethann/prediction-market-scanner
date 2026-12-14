#!/bin/bash
# One-time root tuning for the scanner Pi. Run: sudo bash ~/code/ops/install-pi-tuning.sh
# 1. CPU governor "performance" (ondemand adds wake-up delay when the Pi is idle), persistent via a system unit.
# 2. Delegate the memory controller to user units so MemoryMax= in btc-dashboard.service is enforced.
# 3. Wi-Fi off (the Pi is on Ethernet; wlan0 only adds a second default route). Undo: nmcli radio wifi on
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run with sudo"; exit 1; }
USER_NAME=${SUDO_USER:-pi}

cat > /etc/systemd/system/cpufreq-performance.service <<'UNIT'
[Unit]
Description=Set CPU governor to performance
After=multi-user.target

[Service]
Type=oneshot
ExecStart=/bin/sh -c 'for g in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do echo performance > "$g"; done'

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now cpufreq-performance.service
echo "governor now: $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor)"

mkdir -p /etc/systemd/system/user@.service.d
cat > /etc/systemd/system/user@.service.d/delegate.conf <<'CONF'
[Service]
Delegate=cpu cpuset io memory pids
CONF
systemctl daemon-reload
echo "memory controller delegated; takes effect for user units after: systemctl restart user@$(id -u "$USER_NAME").service (or a reboot)"

nmcli radio wifi off && echo "wi-fi off (persistent across reboots via NetworkManager state)"
echo "done. Verify later with: cat /sys/.../scaling_governor ; systemctl --user show btc-dashboard -p MemoryMax ; nmcli radio wifi"
