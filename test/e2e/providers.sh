#!/usr/bin/env bash
# Provider-specific setup for run.sh. This file is sourced, not executed.

provider_kind_available() {
  command -v kind >/dev/null 2>&1 &&
    command -v docker >/dev/null 2>&1 &&
    docker info >/dev/null 2>&1
}

provider_apple_available() {
  command -v container >/dev/null 2>&1 || return 1
  container system status >/dev/null 2>&1 || return 1
  local version major minor help
  version="$(container --version 2>/dev/null)" || return 1
  [[ "$version" =~ version\ ([0-9]+)\.([0-9]+)\.([0-9]+) ]] || return 1
  major="${BASH_REMATCH[1]}"
  minor="${BASH_REMATCH[2]}"
  ((major > 1 || (major == 1 && minor >= 8))) || return 1
  help="$(container cluster create --help 2>&1)" || return 1
  [[ "$help" == *"--workers"* && "$help" == *"--shared-image-store"* ]]
}

provider_detect() {
  case "$PROVIDER" in
    auto)
      # Preserve the existing kind default when both providers are usable.
      if provider_kind_available; then
        PROVIDER=kind
      elif provider_apple_available; then
        PROVIDER=apple-container
      else
        fail "no usable cluster provider; install kind with a running Docker daemon or Apple Containers 1.8.0 or later with cluster support"
      fi
      ;;
    kind)
      provider_kind_available || fail "PROVIDER=kind requires kind, Docker, and a running Docker daemon"
      ;;
    apple-container)
      provider_apple_available || fail "PROVIDER=apple-container requires Apple Containers 1.8.0 or later, a running service, multi-node clusters, and shared-image-store support"
      ;;
    *)
      fail "unknown PROVIDER=$PROVIDER (expected auto, kind, or apple-container)"
      ;;
  esac
}

provider_existing_clusters() {
  case "$PROVIDER" in
    apple-container) container cluster list -q 2>/dev/null ;;
    kind) kind get clusters 2>/dev/null ;;
  esac
}

provider_warn_existing() {
  local existing
  existing="$(provider_existing_clusters)" || fail "could not enumerate $PROVIDER clusters; refusing to create or delete a cluster"
  if [[ -n "$existing" ]]; then
    warn "existing $PROVIDER cluster(s) detected: ${existing//$'\n'/, }; leaving them untouched (stop them if memory is constrained)"
    if grep -Fxq "$CLUSTER" <<<"$existing"; then
      fail "cluster $CLUSTER already exists; choose a different CLUSTER so the test always creates a dedicated cluster"
    fi
  fi
  if [[ "$PROVIDER" == apple-container ]] && container inspect "$CLUSTER" >/dev/null 2>&1; then
    fail "cluster $CLUSTER already exists; choose a different CLUSTER so the test always creates a dedicated cluster"
  fi
}

provider_create() {
  export KUBECONFIG="$tmp/kubeconfig"
  case "$PROVIDER" in
    apple-container)
      CONTEXT="$CLUSTER"
      step "Creating dedicated Apple Containers cluster $CLUSTER (3 nodes, $APPLE_CPUS CPUs and $APPLE_MEMORY per node)"
      create_attempted=1
      container cluster create \
        --name "$CLUSTER" \
        --node-image "$APPLE_NODE_IMAGE" \
        --cpus "$APPLE_CPUS" \
        --memory "$APPLE_MEMORY" \
        --workers "count=2,cpus=$APPLE_CPUS,memory=$APPLE_MEMORY" \
        --shared-image-store || return 1
      ;;
    kind)
      CONTEXT="kind-$CLUSTER"
      step "Creating dedicated kind cluster $CLUSTER"
      create_attempted=1
      kind create cluster --name "$CLUSTER" --config "$E2E/kind-config.yaml" --wait 120s || return 1
      ;;
  esac
  # Ownership is established only by a successful create. A failed concurrent
  # create must never delete the winner's cluster by name.
  created_cluster=1
}

provider_verify() {
  k get nodes --no-headers >/dev/null || fail "cluster $CLUSTER was created but its kubectl credentials are unavailable"
}

provider_prepare_images() {
  case "$PROVIDER" in
    apple-container)
      container build --progress plain -t "$IMAGE" .
      container image pull "$POSTGRES_IMAGE"
      container image pull "$CURL_IMAGE"
      ;;
    kind)
      docker build -q -t "$IMAGE" .
      docker image inspect "$POSTGRES_IMAGE" >/dev/null 2>&1 || docker pull -q "$POSTGRES_IMAGE"
      docker image inspect "$CURL_IMAGE" >/dev/null 2>&1 || docker pull -q "$CURL_IMAGE"
      local image
      for image in "$IMAGE" "$POSTGRES_IMAGE" "$CURL_IMAGE"; do
        kind load docker-image --name "$CLUSTER" "$image" >/dev/null
      done
      ;;
  esac
}

default_storage_class() {
  k get storageclass -o json | python3 -c '
import json, sys
for item in json.load(sys.stdin)["items"]:
    annotations = item["metadata"].get("annotations", {})
    if (annotations.get("storageclass.kubernetes.io/is-default-class") == "true"
            or annotations.get("storageclass.beta.kubernetes.io/is-default-class") == "true"):
        print(item["metadata"]["name"])
'
}

ensure_storage() {
  local default
  default="$(default_storage_class)" || fail "could not query StorageClasses on context $CONTEXT"
  if [[ -n "$default" ]]; then
    return
  fi
  if [[ "$created_cluster" -ne 1 ]]; then
    fail "context $CONTEXT has no default StorageClass; configure one before running the e2e tests (cluster-wide storage is only installed on script-created clusters)"
  fi
  step "No default StorageClass found; installing the pinned local-path provisioner"
  k apply -f "$E2E/manifests/local-path-storage.yaml" >/dev/null
  k -n local-path-storage rollout status deployment/local-path-provisioner --timeout=120s >/dev/null
  default="$(default_storage_class)" || fail "could not query StorageClasses after installing local-path"
  [[ -n "$default" ]] || fail "local-path StorageClass did not become default"
}

provider_setup() {
  provider_detect
  step "Using $PROVIDER provider"
  provider_warn_existing
  provider_create
  provider_verify
  provider_prepare_images
  ensure_storage
}

provider_cleanup() {
  if [[ "$created_cluster" -ne 1 ]]; then
    if [[ "${create_attempted:-0}" -eq 1 && "${KEEP:-0}" != 1 ]]; then
      warn "cluster creation did not complete; ownership is unconfirmed, so no cluster was deleted"
    fi
    return 0
  fi
  if [[ "${KEEP:-0}" == 1 ]]; then
    step "Keeping $PROVIDER cluster $CLUSTER"
    case "$PROVIDER" in
      apple-container)
        printf 'To use it, run: container cluster write-config --name %s --kubeconfig "$HOME/.kube/config"\n' "$CLUSTER"
        ;;
      kind)
        printf 'To use it, run: kind export kubeconfig --name %s\n' "$CLUSTER"
        ;;
    esac
    return 0
  fi
  step "Deleting $PROVIDER cluster $CLUSTER"
  case "$PROVIDER" in
    apple-container)
      if ! container cluster delete --name "$CLUSTER" >/dev/null; then
        warn "failed to delete Apple Containers cluster $CLUSTER"
        return 1
      fi
      ;;
    kind)
      if ! kind delete cluster --name "$CLUSTER" >/dev/null; then
        warn "failed to delete kind cluster $CLUSTER"
        return 1
      fi
      ;;
  esac
}

cleanup() {
  local status=$?
  local cleanup_status=0
  trap - EXIT
  trap '' HUP INT TERM
  if [[ $status -ne 0 ]]; then
    local ns
    for ns in uatu-bundled uatu-external uatu-nofallback; do
      k -n "$ns" get pods -o wide 2>/dev/null || true
    done
  fi
  provider_cleanup || cleanup_status=$?
  if ! rm -rf "$tmp"; then
    warn "failed to remove temporary directory $tmp"
    [[ "$cleanup_status" -ne 0 ]] || cleanup_status=1
  fi
  # An earlier test failure takes precedence over a cleanup failure.
  [[ "$status" -ne 0 ]] || status="$cleanup_status"
  exit "$status"
}

install_cleanup_traps() {
  trap cleanup EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
}
