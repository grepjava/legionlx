# Starts MySQL on $MYSQL_DATADIR, initializing the data directory first if
# it is empty (standalone mode): root's password from /run/secrets/mysql-password,
# allowed from the network. When run as a replicated Service, Legion's `mysql`
# plugin prepares $MYSQL_DATADIR and writes $MYSQL_DATADIR/my.cnf first.
set -e
: "${MYSQL_DATADIR:=/var/lib/mysql/data}"
if command -v mysqld >/dev/null 2>&1; then
	MYSQLD="$(command -v mysqld)"
elif [ -x /usr/sbin/mysqld ]; then
	MYSQLD=/usr/sbin/mysqld
else
	MYSQLD=/usr/local/libexec/mysqld
fi

if [ ! -f "$MYSQL_DATADIR/mysql.ibd" ]; then
	password=/run/secrets/mysql-password
	if [ ! -s "$password" ]; then
		echo "no password in $password: give the Service the secret mysql-password" >&2
		exit 1
	fi
	pw=$(tr -d '\r\n' <"$password" | sed "s/\\\\/\\\\\\\\/g; s/'/\\\\'/g")
	init="$MYSQL_DATADIR/.init.sql"
	umask 077
	cat >"$init" <<EOF
ALTER USER 'root'@'localhost' IDENTIFIED BY '$pw';
CREATE USER IF NOT EXISTS 'root'@'%' IDENTIFIED BY '$pw';
ALTER USER 'root'@'%' IDENTIFIED BY '$pw';
GRANT ALL PRIVILEGES ON *.* TO 'root'@'%' WITH GRANT OPTION;
FLUSH PRIVILEGES;
EOF
	"$MYSQLD" --no-defaults --datadir="$MYSQL_DATADIR" \
	    --initialize-insecure --init-file="$init" >/dev/null
	rm -f "$init"
fi

if [ -f "$MYSQL_DATADIR/my.cnf" ]; then
	exec "$MYSQLD" --defaults-file="$MYSQL_DATADIR/my.cnf" --log-error-verbosity=2
else
	exec "$MYSQLD" --no-defaults --datadir="$MYSQL_DATADIR" \
	    --bind-address='*' --port=3306 --socket=/tmp/mysql.sock --log-error-verbosity=2
fi
