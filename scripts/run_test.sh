#!/usr/bin/env bash
# Unified test runner for sbpipe (TC-01..TC-18). Exits 0 iff all tests pass & dmesg is clean.
# Usage: sudo ./scripts/run_test.sh [--full | --quick | --bug-test]

set -u

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MOD="${REPO_ROOT}/sbpipe.ko"
TEST_BIN="${REPO_ROOT}/tests/test_sbpipe"
STRESS_BIN="${REPO_ROOT}/tests/stress_sbpipe"
LOG_DIR="${REPO_ROOT}/logs"

STRESS_WRITERS="${STRESS_WRITERS:-6}"
STRESS_READERS="${STRESS_READERS:-6}"
STRESS_DURATION="${STRESS_DURATION:-300}"
MODE="full"

for arg in "$@"; do
    case "${arg}" in
        --quick)    MODE="quick"; STRESS_DURATION=65 ;;
        --full)     MODE="full";  STRESS_DURATION=300 ;;
        --bug-test) MODE="bug";   STRESS_DURATION=20 ;;
        *)          echo "Usage: sudo $0 [--full | --quick | --bug-test]" >&2; exit 1 ;;
    esac
done

[ "$(id -u)" -eq 0 ] || { echo "ERROR: Run with sudo." >&2; exit 1; }
[ -f "${MOD}" ] && [ -x "${TEST_BIN}" ] && [ -x "${STRESS_BIN}" ] || {
    echo "ERROR: Build artifacts missing. Run 'make' first." >&2; exit 1;
}
[ "$(nproc)" -ge 2 ] || { echo "ERROR: Requires >= 2 CPUs (found $(nproc))." >&2; exit 1; }

mkdir -p "${LOG_DIR}"
FAIL=0

pass() { echo "[PASS] $1"; }
fail() { echo "[FAIL] $1"; FAIL=1; }
unload_if_loaded() { lsmod | awk '{print $1}' | grep -qx sbpipe && rmmod sbpipe 2>/dev/null || true; }

echo "=== sbpipe Test Suite (mode=${MODE}, kernel=$(uname -r), CPUs=$(nproc)) ==="
unload_if_loaded
dmesg -C

# --- TC-18: Fault-injection verification mode ---
if [ "${MODE}" = "bug" ]; then
    insmod "${MOD}" || exit 1
    CAUGHT=0
    "${TEST_BIN}" || CAUGHT=1
    "${STRESS_BIN}" -d /dev/sbpipe0 -w "${STRESS_WRITERS}" -r "${STRESS_READERS}" -t "${STRESS_DURATION}" || CAUGHT=1
    unload_if_loaded
    dmesg > "${LOG_DIR}/dmesg_bug_injection.log"
    [ "${CAUGHT}" -eq 1 ] && { pass "TC-18 - Bug detected on BUG_NOLOCK build"; exit 0; }
    fail "TC-18 - Failed to detect BUG_NOLOCK"; exit 1
fi

# --- TC-02: Module parameter capacity ---
TC02=1
if insmod "${MOD}" capacity=32 2>/dev/null; then
    rmmod sbpipe 2>/dev/null || true; TC02=0
elif insmod "${MOD}" capacity=1024; then
    [ "$(cat /sys/module/sbpipe/parameters/capacity)" = "1024" ] || TC02=0
    "${TEST_BIN}" --check-capacity 1024 || TC02=0
    rmmod sbpipe || TC02=0
else
    TC02=0
fi
[ "${TC02}" -eq 1 ] && pass "TC-02 - capacity param (reject <64, honor 1024)" || fail "TC-02 - capacity param"

# --- TC-01: Default load & auto /dev, /sys, /proc registration ---
insmod "${MOD}" || { fail "TC-01 - insmod failed"; exit 1; }
MAJOR="$(awk '$2 == "sbpipe" { print $1; exit }' /proc/devices)"
if [ "$(cat /sys/module/sbpipe/parameters/capacity)" = "4096" ] && \
   [ -c /dev/sbpipe0 ] && [ -c /dev/sbpipe1 ] && \
   [ "$(cat /sys/class/sbpipe/sbpipe0/dev)" = "${MAJOR}:0" ] && \
   [ "$(cat /sys/class/sbpipe/sbpipe1/dev)" = "${MAJOR}:1" ]; then
    pass "TC-01 - Auto-created /dev/sbpipe0 & /dev/sbpipe1 (major=${MAJOR}, cap=4096)"
else
    fail "TC-01 - Device registration mismatch"; unload_if_loaded; exit 1
fi

# --- TC-03..TC-14: Functional & concurrency suite ---
"${TEST_BIN}" && pass "TC-03..TC-14 - Functional test suite" || fail "TC-03..TC-14 - Functional test suite"

# --- TC-16: Multi-threaded stress test ---
"${STRESS_BIN}" -d /dev/sbpipe0 -w "${STRESS_WRITERS}" -r "${STRESS_READERS}" -t "${STRESS_DURATION}" \
    && pass "TC-16 - Stress (${STRESS_WRITERS}W+${STRESS_READERS}R, ${STRESS_DURATION}s)" \
    || fail "TC-16 - Stress test"

# --- TC-15: rmmod protection while open & clean teardown ---
TC15=1
exec 3</dev/sbpipe0
rmmod sbpipe 2>/dev/null && TC15=0
exec 3<&-
rmmod sbpipe || TC15=0
if lsmod | awk '{print $1}' | grep -qx sbpipe || \
   [ -e /dev/sbpipe0 ] || [ -e /dev/sbpipe1 ] || [ -d /sys/class/sbpipe ] || \
   grep -qw sbpipe /proc/devices; then
    TC15=0
fi
[ "${TC15}" -eq 1 ] && pass "TC-15 - rmmod protection & clean teardown" || fail "TC-15 - rmmod teardown"

# --- TC-17: Kernel dmesg audit ---
dmesg > "${LOG_DIR}/dmesg_final.log"
if grep -En 'Oops|BUG:|WARNING:|Call Trace|KASAN|UBSAN|lockdep|possible deadlock|sleeping function|INFO: task .* blocked' \
    "${LOG_DIR}/dmesg_final.log"; then
    fail "TC-17 - Kernel dmesg reported errors (see ${LOG_DIR}/dmesg_final.log)"
else
    pass "TC-17 - Kernel dmesg clean (${LOG_DIR}/dmesg_final.log)"
fi

echo "=== FINAL EXIT: ${FAIL} ==="
exit "${FAIL}"
