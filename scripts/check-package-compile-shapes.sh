#!/usr/bin/env bash
# Checks the compiled archive of the go-redis package itself.
#
# Generic instantiations whose type argument is a go-redis struct that embeds
# cmdable (for example weak.Pointer[ClusterClient] or
# runtime.AddCleanup[Client]) make the compiler emit a shape wrapper for every
# promoted command method. That inflates the package archive and makes compiling
# go-redis take a lot of memory (golang/go#56718, issues #4468 and #4543).
#
# The package must not emit wrappers for go-redis' own command methods, and its
# shape function count must stay small. See scripts/check-import-archive-size.sh
# for the importer side of the same problem.
set -euo pipefail

max_shape_funcs="${MAX_PACKAGE_SHAPE_FUNCS:-512}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "${repo_root}"
archive="$(go list -export -f '{{.Export}}' github.com/redis/go-redis/v9)"
shape_funcs="$(go tool nm "${archive}" | awk '$2 == "T" && $3 ~ /^go\.shape\./' | wc -l | tr -d ' ')"
cmdable_wrappers="$(
	go tool nm "${archive}" |
		awk '$2 == "T" && $3 ~ /^go\.shape\./ && $3 ~ /\.(ACLCat|Append|Get|Set|HGet|ZAdd)$/' |
		wc -l | tr -d ' '
)"

echo "package archive: ${archive}"
echo "go.shape functions: ${shape_funcs} (limit ${max_shape_funcs})"
echo "cmdable method wrappers: ${cmdable_wrappers} (limit 0)"

if [ "${shape_funcs}" -gt "${max_shape_funcs}" ] || [ "${cmdable_wrappers}" -gt 0 ]; then
	echo "FAIL: compiling go-redis emits shape wrappers for command methods." >&2
	echo "Most likely a generic type (weak.Pointer, runtime.AddCleanup, ...) is" >&2
	echo "instantiated with Client, ClusterClient, AutoPipeliner or another struct" >&2
	echo "that embeds cmdable. Use a non-generic ref holder instead (generic_shape.go)." >&2
	go tool nm "${archive}" |
		awk '$2 == "T" && $3 ~ /^go\.shape\./ && $3 ~ /\.(ACLCat|Append|Get|Set|HGet|ZAdd)$/' |
		head -5 >&2
	exit 1
fi
