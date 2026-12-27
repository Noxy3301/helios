#!/bin/bash
# Kills the storage server and starts it again on the same data. The server
# inherits the environment, so the caller can arm a debug sync point; for
# arrive_and_wait:8:9 it reports to the pipe sync_point.arrived and waits on
# sync_point.release, both in helios_data/logs.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../../.."

# A killed server keeps the port and the lock on helios_data until it is gone.
PID=$(cat /tmp/helios_storage.pid)
./scripts/stop_server.sh
while kill -0 "$PID" 2>/dev/null; do sleep 0.05; done

PIPE=helios_data/logs/sync_point
rm -f $PIPE.arrived $PIPE.release
mkfifo $PIPE.arrived $PIPE.release
# Opened for both directions, so that neither side sees an end of file.
exec 8<>$PIPE.arrived 9<>$PIPE.release
./scripts/start_server.sh >/dev/null

# The port opens once recovery is done.
until (exec 3<>/dev/tcp/127.0.0.1/9999) 2>/dev/null; do
  kill -0 "$(cat /tmp/helios_storage.pid)"
  sleep 0.05
done
