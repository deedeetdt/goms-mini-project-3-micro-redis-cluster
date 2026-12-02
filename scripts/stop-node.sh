#!/bin/sh
exec python3 "$(dirname "$0")/cluster.py" stop-node "$@"
