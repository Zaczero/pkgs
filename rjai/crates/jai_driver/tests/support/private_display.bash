#!/usr/bin/env bash
# Run one desktop fixture on an independent software display.
set -euo pipefail
export LIBGL_ALWAYS_SOFTWARE=1
XAUTHORITY=$(mktemp)
export XAUTHORITY
server=
cleanup() {
    rm -f "$XAUTHORITY"
    if [[ -n $server ]]; then
        # A startup error or group timeout may already have stopped Xvfb.
        if ! kill "$server" 2>/dev/null; then
            wait "$server"
            exit 1
        fi
        wait "$server"
    fi
}
trap cleanup EXIT

# Xvfb reads the cookie (not the display number) from -auth at startup.
# Give clients the same cookie under the actual display once it is bound.
cookie=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
xauth source - <<<"add :0 . $cookie"

# -displayfd allocates a display atomically, unlike the lock-file scan
# in xvfb-run -a. Keep it alive across the clipboard's last disconnect.
exec 3< <(exec Xvfb -displayfd 1 -screen 0 640x480x24 -noreset -nolisten tcp -auth "$XAUTHORITY")
server=$!
if ! read -r display <&3; then
    echo 'Xvfb exited before reporting a display' >&2
    exit 1
fi
exec 3<&-
export DISPLAY=:$display
xauth source - <<<"add $DISPLAY . $cookie"
"$@"
