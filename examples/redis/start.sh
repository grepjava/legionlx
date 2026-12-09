# Starts Redis (or Valkey) on $REDIS_DATADIR. When run as a replicated
# Service, Legion's `redis` plugin prepares $REDIS_DATADIR and writes
# $REDIS_DATADIR/redis.conf (including legion-replication.conf) first.
set -e
: "${REDIS_DATADIR:=${VALKEY_DATADIR:-/data}}"
if command -v redis-server >/dev/null 2>&1; then
	SERVER="$(command -v redis-server)"
elif command -v valkey-server >/dev/null 2>&1; then
	SERVER="$(command -v valkey-server)"
else
	SERVER=/usr/bin/redis-server
fi

if [ -f "$REDIS_DATADIR/redis.conf" ]; then
	exec "$SERVER" "$REDIS_DATADIR/redis.conf"
else
	exec "$SERVER" --dir "$REDIS_DATADIR" --protected-mode no
fi
