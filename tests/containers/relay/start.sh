#! /usr/bin/env bash
set -e

# Usage: set GATEWAY_HOST, HOST_ADDRESS and HOST_PORT
for required in GATEWAY_HOST HOST_ADDRESS HOST_PORT; do
    if [ -z "${!required}" ]; then
        echo "Usage: GATEWAY_HOST=<host> HOST_ADDRESS=<host> HOST_PORT=<port> $0"
        exit 1
    fi
done

# Relay the gateway's repeater traffic to the test, and the test's to the gateway
socat UDP4-LISTEN:20011,fork,reuseaddr UDP4:"$HOST_ADDRESS":"$HOST_PORT" &
exec socat UDP4-LISTEN:20012,fork,reuseaddr UDP4:"$GATEWAY_HOST":20010
