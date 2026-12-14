#!/usr/bin/env bash
# Checks the compiled archive of a package that only references go-redis
# types.
#
# A generic instantiation whose type argument is a go-redis struct with
# embedded command methods (for example atomic.Pointer[AutoPipeliner] or
# weak.Pointer[Client]) is compiled again in every importing package, with a
# wrapper for each promoted method. That adds megabytes to the archive of every
# importer. See https://github.com/redis/go-redis/issues/4468 and
# https://github.com/golang/go/issues/56718.
#
# Fails if the archive is larger than MAX_IMPORT_ARCHIVE_BYTES or has more
# than MAX_IMPORT_SHAPE_FUNCS go.shape functions.
set -euo pipefail

max_bytes="${MAX_IMPORT_ARCHIVE_BYTES:-3145728}"
max_shape_funcs="${MAX_IMPORT_SHAPE_FUNCS:-64}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
go_version="$(awk '/^go /{print $2; exit}' "${repo_root}/go.mod")"

work_dir="$(mktemp -d "${TMPDIR:-/tmp}/go-redis-importsize.XXXXXX")"
cleanup() {
	case "${work_dir}" in
	*/go-redis-importsize.*)
		if [ -d "${work_dir}" ]; then
			rm -rf -- "${work_dir}"
		fi
		;;
	esac
}
trap cleanup EXIT

cat > "${work_dir}/go.mod" <<EOF
module example.com/importsize

go ${go_version}

require github.com/redis/go-redis/v9 v9.0.0
EOF
# go mod edit quotes the path if needed (for example, if it has spaces).
(cd "${work_dir}" && go mod edit -replace "github.com/redis/go-redis/v9=${repo_root}")

cat > "${work_dir}/importsize.go" <<'EOF'
package importsize

import "github.com/redis/go-redis/v9"

var (
	Options          *redis.Options
	Client           *redis.Client
	ClusterOptions   *redis.ClusterOptions
	ClusterClient    *redis.ClusterClient
	RingOptions      *redis.RingOptions
	Ring             *redis.Ring
	FailoverOptions  *redis.FailoverOptions
	SentinelClient   *redis.SentinelClient
	UniversalOptions *redis.UniversalOptions
	Universal        redis.UniversalClient
	MultiDBOptions   *redis.MultiDBOptions
	MultiDBClient    *redis.MultiDBClient
	AutoPipeliner    *redis.AutoPipeliner
	Conn             *redis.Conn
	Tx               *redis.Tx
	Pipeline         *redis.Pipeline
	Pipeliner        redis.Pipeliner
	PubSub           *redis.PubSub
	Cmdable          redis.Cmdable
)
EOF

cd "${work_dir}"
archive="$(go list -mod=mod -export -f '{{.Export}}' .)"
size="$(wc -c < "${archive}" | tr -d ' ')"
shape_funcs="$(go tool nm "${archive}" | awk '$2 == "T" && $3 ~ /^go\.shape\./' | wc -l | tr -d ' ')"

echo "importer archive: ${size} bytes (limit ${max_bytes})"
echo "go.shape functions: ${shape_funcs} (limit ${max_shape_funcs})"

if [ "${size}" -gt "${max_bytes}" ] || [ "${shape_funcs}" -gt "${max_shape_funcs}" ]; then
	echo "FAIL: importing go-redis makes the importer's archive too large." >&2
	echo "Most likely a generic type (atomic.Pointer, weak.Pointer, ...) is instantiated" >&2
	echo "with a go-redis struct that embeds command methods. Largest go.shape types:" >&2
	go tool nm "${archive}" |
		sed -nE 's/^ *[0-9a-f]+ T (go\.shape\..*)\.[A-Za-z0-9_]+$/\1/p' |
		sort | uniq -c | sort -rn | head -5 | cut -c1-300 >&2
	exit 1
fi
