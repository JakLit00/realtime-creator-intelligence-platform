#!/bin/sh

set -eu

MONGODB_PASSWORD="$(cat /run/secrets/mongo_monitor)"

if [ -z "$MONGODB_PASSWORD" ]; then
    echo "Missing MongoDB monitoring credentials." >&2
    exit 1
fi

export MONGODB_PASSWORD

exec /bin/mongodb_exporter "$@"
