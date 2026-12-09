# Starts MariaDB on $MARIADB_DATADIR, initializing the data directory first if
# it is empty (standalone mode): root's password from /run/secrets/mariadb-password,
# allowed from the network. When run as a replicated Service, Legion's `mariadb`
# plugin prepares $MARIADB_DATADIR and writes $MARIADB_DATADIR/my.cnf first.
set -e
: "${MARIADB_DATADIR:=${MYSQL_DATADIR:-/var/lib/mysql/data}}"
if command -v mariadbd >/dev/null 2>&1; then
	MARIADBD="$(command -v mariadbd)"
elif [ -x /usr/sbin/mariadbd ]; then
	MARIADBD=/usr/sbin/mariadbd
elif command -v mysqld >/dev/null 2>&1; then
	MARIADBD="$(command -v mysqld)"
else
	MARIADBD=/usr/sbin/mysqld
fi

if [ ! -f "$MARIADB_DATADIR/ibdata1" ]; then
	password=/run/secrets/mariadb-password
	[ -s "$password" ] || password=/run/secrets/mysql-password
	if [ ! -s "$password" ]; then
		echo "no password in $password: give the Service the secret mariadb-password" >&2
		exit 1
	fi
	pw=$(tr -d '\r\n' <"$password" | sed "s/\\\\/\\\\\\\\/g; s/'/\\\\'/g")
	mariadb-install-db --no-defaults \
	    --datadir="$MARIADB_DATADIR" \
	    --auth-root-authentication-method=normal \
	    --skip-test-db >/dev/null
	init="$MARIADB_DATADIR/.init.sql"
	umask 077
	cat >"$init" <<EOF
ALTER USER 'root'@'localhost' IDENTIFIED BY '$pw';
CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY '$pw';
ALTER USER 'root'@'%' IDENTIFIED BY '$pw';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION;
FLUSH PRIVILEGES;
EOF
	"$MARIADBD" --no-defaults --datadir="$MARIADB_DATADIR" --bootstrap <"$init" >/dev/null
	rm -f "$init"
fi

if [ -f "$MARIADB_DATADIR/my.cnf" ]; then
	exec "$MARIADBD" --defaults-file="$MARIADB_DATADIR/my.cnf"
else
	exec "$MARIADBD" --no-defaults --datadir="$MARIADB_DATADIR" \
	    --bind-address=0.0.0.0 --port=3306 --socket=/tmp/mysql.sock
fi
