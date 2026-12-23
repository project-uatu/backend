#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../.."
# shellcheck source=providers.sh
source test/e2e/providers.sh

PYTHON3="$(command -v python3)"
step() { :; }
warn() { printf 'WARNING: %s\n' "$*" >&2; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
k() { kubectl --context "$CONTEXT" "$@"; }

pass() { printf 'ok - %s\n' "$1"; }
assert_eq() {
  [[ "$1" == "$2" ]] || fail "expected '$2', got '$1'"
}
assert_log_contains() {
  if ! grep -Fq -- "$1" "$CALL_LOG"; then
    cat "$CALL_LOG" >&2
    fail "missing log entry: $1"
  fi
}
assert_log_not_contains() {
  if grep -Fq -- "$1" "$CALL_LOG"; then
    cat "$CALL_LOG" >&2
    fail "unexpected log entry: $1"
  fi
}

new_sandbox() {
  SANDBOX="$(mktemp -d)"
  trap 'rm -rf "$SANDBOX"' EXIT
  mkdir -p "$SANDBOX/bin"
  CALL_LOG="$SANDBOX/calls"
  STORAGE_READY="$SANDBOX/storage-ready"
  STORAGE_JSON='{"items":[]}'
  EXISTING_CLUSTERS=''
  CONTAINER_VERSION='container CLI version 1.8.0'
  export CALL_LOG STORAGE_READY STORAGE_JSON EXISTING_CLUSTERS CONTAINER_VERSION
  : >"$CALL_LOG"
  ln -s "$PYTHON3" "$SANDBOX/bin/python3"
  PATH="$SANDBOX/bin:/usr/bin:/bin"
  export PATH
}

make_container() {
  cat >"$SANDBOX/bin/container" <<'EOF'
#!/usr/bin/env bash
echo "container $*" >>"$CALL_LOG"
if [[ "${1:-}" == "--version" ]]; then
  printf '%s\n' "$CONTAINER_VERSION"
  exit 0
fi
if [[ -n "${FAIL_LIST:-}" && "${1:-} ${2:-}" == "cluster list" ]]; then
  exit 1
fi
if [[ -n "${FAIL_CREATE:-}" && "${1:-} ${2:-} ${3:-}" == "cluster create --name" ]]; then
  exit 1
fi
if [[ -n "${FAIL_DELETE:-}" && "${1:-} ${2:-}" == "cluster delete" ]]; then
  exit 1
fi
case "${1:-} ${2:-}" in
  "system status") exit 0 ;;
  "inspect "*) exit 1 ;;
  "cluster create")
    if [[ "${3:-}" == "--help" ]]; then
      printf '%s\n' '--workers --shared-image-store'
    fi
    ;;
  "cluster list") printf '%s\n' "${EXISTING_CLUSTERS:-}" ;;
esac
EOF
  chmod +x "$SANDBOX/bin/container"
}

make_kind() {
  cat >"$SANDBOX/bin/kind" <<'EOF'
#!/usr/bin/env bash
echo "kind $*" >>"$CALL_LOG"
if [[ "${1:-} ${2:-}" == "get clusters" ]]; then
  printf '%s\n' "${EXISTING_CLUSTERS:-}"
fi
EOF
  chmod +x "$SANDBOX/bin/kind"
}

make_docker() {
  cat >"$SANDBOX/bin/docker" <<'EOF'
#!/usr/bin/env bash
echo "docker $*" >>"$CALL_LOG"
EOF
  chmod +x "$SANDBOX/bin/docker"
}

make_kubectl() {
  cat >"$SANDBOX/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
echo "kubectl $*" >>"$CALL_LOG"
if [[ "$*" == *"get storageclass -o json"* ]]; then
  if [[ -f "$STORAGE_READY" ]]; then
    printf '%s\n' '{"items":[{"metadata":{"name":"standard","annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}]}'
  else
    printf '%s\n' "$STORAGE_JSON"
  fi
elif [[ "$*" == *"apply -f"* && "$*" == *"local-path-storage.yaml"* ]]; then
  : >"$STORAGE_READY"
fi
EOF
  chmod +x "$SANDBOX/bin/kubectl"
}

use_default_storage() {
  STORAGE_JSON='{"items":[{"metadata":{"name":"standard","annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}]}'
  export STORAGE_JSON
}

setup_globals() {
  CLUSTER=uatu-test
  CONTEXT=''
  IMAGE=uatu:e2e
  POSTGRES_IMAGE=postgres:17
  CURL_IMAGE=curlimages/curl:8.10.1
  APPLE_CPUS=2
  APPLE_MEMORY=3g
  APPLE_NODE_IMAGE=kindest/node:test
  E2E=test/e2e
  KEEP=0
  created_cluster=0
  create_attempted=0
  tmp="$SANDBOX"
}

test_auto_prefers_kind() (
  new_sandbox
  make_container
  make_kind
  make_docker
  PROVIDER=auto
  provider_detect
  assert_eq "$PROVIDER" kind
  pass 'auto detection preserves the kind default'
)

test_auto_falls_back_to_apple() (
  new_sandbox
  make_container
  PROVIDER=auto
  provider_detect
  assert_eq "$PROVIDER" apple-container
  pass 'auto detection falls back to Apple Containers'
)

test_manual_provider_override() (
  new_sandbox
  make_container
  make_kind
  make_docker
  PROVIDER=apple-container
  provider_detect
  assert_eq "$PROVIDER" apple-container
  pass 'manual provider selection overrides auto detection'
)

test_apple_version_requirement() (
  new_sandbox
  make_container
  CONTAINER_VERSION='container CLI version 1.7.1'
  export CONTAINER_VERSION
  PROVIDER=apple-container
  if (provider_detect) >/dev/null 2>&1; then
    fail 'Apple Containers 1.7.1 unexpectedly passed detection'
  fi
  pass 'Apple Containers versions without reliable kubeconfig handling are rejected'
)

test_apple_setup() (
  new_sandbox
  make_container
  make_kubectl
  use_default_storage
  setup_globals
  PROVIDER=apple-container
  provider_setup
  assert_eq "$created_cluster" 1
  assert_eq "$CONTEXT" uatu-test
  assert_log_contains 'container cluster create --name uatu-test --node-image kindest/node:test --cpus 2 --memory 3g --workers count=2,cpus=2,memory=3g --shared-image-store'
  assert_log_contains 'container build --progress plain -t uatu:e2e .'
  assert_log_contains 'container image pull postgres:17'
  assert_log_contains 'container image pull curlimages/curl:8.10.1'
  assert_log_contains 'kubectl --context uatu-test get nodes --no-headers'
  pass 'Apple setup creates an isolated three-node cluster and prepares images'
)

test_kind_setup() (
  new_sandbox
  make_kind
  make_docker
  make_kubectl
  use_default_storage
  setup_globals
  PROVIDER=kind
  provider_setup
  assert_eq "$created_cluster" 1
  assert_eq "$CONTEXT" kind-uatu-test
  assert_log_contains 'kind create cluster --name uatu-test --config test/e2e/kind-config.yaml --wait 120s'
  assert_log_contains 'kind load docker-image --name uatu-test uatu:e2e'
  pass 'kind setup retains the existing cluster and image workflow'
)

test_storage_installation() (
  new_sandbox
  make_kubectl
  setup_globals
  PROVIDER=apple-container
  CONTEXT=uatu-test
  created_cluster=1
  ensure_storage
  assert_log_contains 'kubectl --context uatu-test apply -f test/e2e/manifests/local-path-storage.yaml'
  assert_log_contains 'kubectl --context uatu-test -n local-path-storage rollout status deployment/local-path-provisioner --timeout=120s'
  pass 'a missing default StorageClass is installed on a script-created cluster'
)

test_external_storage_is_not_changed() (
  new_sandbox
  make_kubectl
  setup_globals
  CONTEXT=existing
  created_cluster=0
  if (ensure_storage) >/dev/null 2>&1; then
    fail 'external context without storage unexpectedly succeeded'
  fi
  assert_log_not_contains 'apply -f'
  pass 'an external context without storage fails without cluster-wide changes'
)

test_failed_create_preserves_ownership() (
  new_sandbox
  make_container
  setup_globals
  PROVIDER=apple-container
  FAIL_CREATE=1
  export FAIL_CREATE
  if provider_create; then
    fail 'a failed cluster create unexpectedly succeeded'
  fi
  assert_eq "$created_cluster" 0
  assert_eq "$create_attempted" 1
  provider_cleanup >/dev/null 2>&1
  assert_log_not_contains 'cluster delete'
  pass 'a failed create never deletes a cluster owned by another run'
)

test_discovery_failure_stops_setup() (
  new_sandbox
  make_container
  setup_globals
  PROVIDER=apple-container
  FAIL_LIST=1
  export FAIL_LIST
  if (provider_warn_existing) >/dev/null 2>&1; then
    fail 'cluster discovery failure unexpectedly succeeded'
  fi
  assert_log_not_contains 'cluster create'
  assert_log_not_contains 'cluster delete'
  pass 'cluster discovery errors stop setup before ownership can be ambiguous'
)

test_existing_cluster_warning_and_collision() (
  new_sandbox
  make_container
  setup_globals
  PROVIDER=apple-container
  EXISTING_CLUSTERS=other
  export EXISTING_CLUSTERS
  output="$(provider_warn_existing 2>&1)"
  [[ "$output" == *'leaving them untouched'* ]] || fail 'existing cluster warning was not emitted'
  EXISTING_CLUSTERS=$'other\nuatu-test'
  export EXISTING_CLUSTERS
  if (provider_warn_existing) >/dev/null 2>&1; then
    fail 'an existing target cluster name unexpectedly succeeded'
  fi
  pass 'existing clusters are warned about and target name collisions fail'
)

test_cleanup_ownership_and_keep() (
  new_sandbox
  make_container
  setup_globals
  PROVIDER=apple-container
  created_cluster=0
  provider_cleanup
  assert_log_not_contains 'cluster delete'
  created_cluster=1
  KEEP=1
  provider_cleanup >/dev/null
  assert_log_not_contains 'cluster delete'
  KEEP=0
  provider_cleanup
  assert_log_contains 'container cluster delete --name uatu-test'
  pass 'cleanup deletes only owned clusters and honors KEEP=1'
)

test_cleanup_failure_is_returned() (
  new_sandbox
  make_container
  setup_globals
  PROVIDER=apple-container
  created_cluster=1
  FAIL_DELETE=1
  export FAIL_DELETE
  if provider_cleanup >/dev/null 2>&1; then
    fail 'cluster deletion failure unexpectedly returned success'
  fi
  assert_log_contains 'container cluster delete --name uatu-test'
  pass 'cluster deletion failures are returned to the caller'
)

test_top_level_cleanup_status() (
  new_sandbox
  setup_globals
  provider_cleanup() { return 1; }
  k() { :; }
  tmp="$SANDBOX/tmp"
  mkdir -p "$tmp"
  if (cleanup) >/dev/null 2>&1; then
    fail 'top-level cleanup hid a provider cleanup failure'
  else
    assert_eq "$?" 1
  fi
  mkdir -p "$tmp"
  if (set +e; bash -c 'exit 23'; cleanup) >/dev/null 2>&1; then
    fail 'top-level cleanup unexpectedly succeeded after a test failure'
  else
    assert_eq "$?" 23
  fi
  pass 'top-level cleanup propagates failures and preserves earlier test status'
)

test_signal_cleanup() (
  new_sandbox
  setup_globals
  mkdir -p "$SANDBOX/tmp"
  cat >"$SANDBOX/signal-test.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
source "$1"
tmp="$2/tmp"
CLUSTER=uatu-test
PROVIDER=apple-container
KEEP=0
created_cluster=1
create_attempted=1
step() { :; }
warn() { :; }
fail() { exit 1; }
k() { :; }
provider_cleanup() { echo 'provider cleanup' >>"$CALL_LOG"; }
install_cleanup_traps
kill -TERM $$
EOF
  if bash "$SANDBOX/signal-test.sh" "$PWD/test/e2e/providers.sh" "$SANDBOX"; then
    fail 'signal test unexpectedly returned success'
  else
    assert_eq "$?" 143
  fi
  assert_log_contains 'provider cleanup'
  pass 'SIGTERM routes through cluster cleanup and preserves the signal status'
)

test_auto_prefers_kind
test_auto_falls_back_to_apple
test_manual_provider_override
test_apple_version_requirement
test_apple_setup
test_kind_setup
test_storage_installation
test_external_storage_is_not_changed
test_failed_create_preserves_ownership
test_discovery_failure_stops_setup
test_existing_cluster_warning_and_collision
test_cleanup_ownership_and_keep
test_cleanup_failure_is_returned
test_top_level_cleanup_status
test_signal_cleanup
printf 'All e2e provider tests passed\n'
