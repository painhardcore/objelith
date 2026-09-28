#!/bin/sh
# Sets each OBJELITH_<NAME> given as OBJELITH_<NAME>_FILE from that file, for Docker and
# Kubernetes secrets (OBJELITH_USERS_FILE is a path the server reads itself), then runs
# objelith with the container's arguments: disks, or `admin ...` and `import ...`.
set -e
for var in $(env | sed -n 's/^\(OBJELITH_[A-Z0-9_]*\)_FILE=.*/\1/p'); do
  [ "$var" = OBJELITH_USERS ] && continue
  file=$(printenv "${var}_FILE")
  [ -r "$file" ] || { echo "objelith: ${var}_FILE: cannot read $file" >&2; exit 1; }
  export "$var=$(cat "$file")"
  unset "${var}_FILE"
done
exec objelith "$@"
