#!/usr/bin/env bash
# Compiles the repository and runs the unit tests that need no external service.
# Used by .github/workflows/unit-tests.yml. Run it locally with: bash scripts/unit-tests.sh

# Only packages whose tests were read and use no real database, server or push provider.
# Do not replace the list with ./... because some older tests read and write real databases.
# Read all _test.go files of a package, including init and TestMain, before adding it.
# A regular expression after the package limits the run to the matching tests.
TESTS='
./internal/api
./internal/api/jssdk
./internal/msggateway
./internal/msgtransfer
./internal/push
./internal/push/offlinepush
./internal/push/offlinepush/dummy
./internal/push/offlinepush/fcm
./internal/push/offlinepush/getui
./internal/push/offlinepush/jpush
./internal/push/offlinepush/jpush/body
./internal/rpc/auth
./internal/rpc/conversation
./internal/rpc/group
./internal/rpc/incrversion
./internal/rpc/msg
./internal/rpc/relation
./internal/rpc/third
./internal/rpc/user
./internal/tools/cron ^TestCron
./pkg/authverify
./pkg/common/cmd
./pkg/common/convert
./pkg/common/prommetrics
./pkg/common/startrpc ^TestRPCLoggers
./pkg/common/storage/cache/cachekey
./pkg/common/storage/cache/redis ^Test(Lua|StandaloneGateway|Cache|KnownIssue|SetMessageBySeqs|MallocScript_)
./pkg/common/storage/controller
./pkg/common/storage/database/mgo ^TestUpdateMsgs
./pkg/common/webhook
./pkg/localcache ^Test(AC[0-9]|Cache|ExpirationLRU|KnownIssue)
./pkg/localcache/link
./pkg/localcache/lru
./pkg/msgprocessor
./pkg/notification
./pkg/notification/grouphash
./pkg/rpccache
./pkg/tools/batcher
./pkg/tools/keyqueue
./pkg/util/logredact
'

# Packages with a known data race, tested without -race. Remove a package once its race is fixed,
# and do not add packages to make the check pass.
# pkg/localcache: the eviction callback reads the value without a lock, see lru/lru_lazy.go.
NO_RACE='
./pkg/localcache
'

set -o pipefail
# UNIT_TESTS_DIR runs this copy of the script against another checkout.
cd "${UNIT_TESTS_DIR:-$(dirname "${BASH_SOURCE[0]}")/..}" || exit 1

failed=""
ran=0
out=$(mktemp) || exit 1
trap 'rm -f "$out"' EXIT

run() {
  echo "+ $*"
  "$@" 2>&1 | tee "$out"
  local code=$?
  [ "$code" -eq 0 ] || failed="$failed
  $*"
  return "$code"
}

go_test() {
  run go test -timeout 300s "$@"
  ran=$((ran + $(grep -E '^ok[[:space:]]' "$out" | grep -cv 'no tests to run')))
}

# Some tests touch known races of the product code and are left out by -race. Their packages have a
# test file with a !race build tag.
has_tests_without_race() {
  grep -Eqs '^//go:build .*!race' "$1"/*_test.go
}

run go build ./... || exit 1

race=() plain=()
while read -r pkg pattern; do
  [ -n "$pkg" ] || continue
  # Packages that only exist on other branches.
  [ -d "$pkg" ] || { echo "skipped, not on this branch: $pkg"; continue; }
  no_race=""
  grep -Fxq -- "$pkg" <<<"$NO_RACE" && no_race=1
  if [ -n "$pattern" ]; then
    [ -n "$no_race" ] || go_test -race -run "$pattern" "$pkg"
    if [ -n "$no_race" ] || has_tests_without_race "$pkg"; then go_test -run "$pattern" "$pkg"; fi
  else
    [ -n "$no_race" ] || race+=("$pkg")
    if [ -n "$no_race" ] || has_tests_without_race "$pkg"; then plain+=("$pkg"); fi
  fi
done <<<"$TESTS"
[ "${#race[@]}" -eq 0 ] || go_test -race "${race[@]}"
[ "${#plain[@]}" -eq 0 ] || go_test "${plain[@]}"

if [ "$ran" -eq 0 ]; then
  echo "No test ran, check the list in scripts/unit-tests.sh"
  exit 1
fi
if [ -n "$failed" ]; then
  echo "FAILED:$failed"
  exit 1
fi
echo "All checks passed, $ran packages tested"
