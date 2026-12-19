#!/usr/bin/env bash
# Enforces HANDOFF.md invariants 1 and 2: joiner/core/ performs no I/O, reads no
# clocks, has no threads and uses no randomness.
#
# Usage: check_core_purity.sh [core_dir]     scan core_dir (default joiner/core)
#        check_core_purity.sh --self-test     prove the check catches violations
#
# Matching is case-sensitive and covers comments too. The five patterns from
# HANDOFF.md 0.2 are matched literally (so core code must not contain the
# substrings `rand` or `time(`, e.g. no `operand`, no `key_time(`). The extra
# patterns are stricter additions; see docs/DECISIONS.md (D-004).
set -euo pipefail

# Literal substrings (grep -F).
FIXED_PATTERNS=(
  # HANDOFF.md 0.2, verbatim:
  'chrono::system_clock'
  'steady_clock'
  'time('
  'rand'
  'random_device'
  # Additions:
  'high_resolution_clock'
  'std::thread'
  'std::jthread'
  'std::async'
  'getenv'
  'fopen'
  'std::cout'
  'std::cerr'
  'absl::Now'
  'absl::SleepFor'
)

# Banned includes (grep -E): clocks, threads, sync, randomness, I/O.
INCLUDE_PATTERN='#[[:space:]]*include[[:space:]]*[<"](chrono|ctime|time\.h|sys/.*|thread|future|mutex|shared_mutex|condition_variable|atomic|semaphore|stop_token|random|iostream|fstream|cstdio|stdio\.h|filesystem|unistd\.h|absl/random/.*|absl/synchronization/.*|absl/time/clock\.h|spdlog/.*|librdkafka/.*|aws/.*|sw/redis\+\+/.*|grpcpp/.*|prometheus/.*)[>"]'

scan() {
  local dir="$1"
  if [[ ! -d "$dir" ]]; then
    echo "core purity: directory $dir not found" >&2
    return 2
  fi
  local files=()
  while IFS= read -r -d '' f; do files+=("$f"); done < <(
    find "$dir" -type f \( -name '*.h' -o -name '*.hh' -o -name '*.hpp' \
      -o -name '*.cc' -o -name '*.cpp' -o -name '*.inc' \) -print0 | sort -z)
  if [[ ${#files[@]} -eq 0 ]]; then
    echo "core purity: OK ($dir has no source files yet)"
    return 0
  fi

  local failed=0 pattern
  for pattern in "${FIXED_PATTERNS[@]}"; do
    if grep -nF -- "$pattern" "${files[@]}" /dev/null; then
      echo "core purity: forbidden token '$pattern'" >&2
      failed=1
    fi
  done
  if grep -nE -- "$INCLUDE_PATTERN" "${files[@]}" /dev/null; then
    echo "core purity: forbidden #include" >&2
    failed=1
  fi

  if [[ $failed -ne 0 ]]; then
    echo "core purity: FAILED. joiner/core must stay pure (HANDOFF.md section 0)." >&2
    return 1
  fi
  echo "core purity: OK (${#files[@]} files in $dir)"
}

self_test() {
  local tmp
  tmp="$(mktemp -d)"
  trap 'rm -rf "$tmp"' RETURN

  printf 'int Add(int a, int b) { return a + b; }\n' > "$tmp/clean.cc"
  if ! scan "$tmp" > /dev/null; then
    echo "self-test: clean file was rejected" >&2
    return 1
  fi
  rm "$tmp/clean.cc"

  local bad=(
    'auto t = std::chrono::system_clock::now();'
    'auto t = std::chrono::steady_clock::now();'
    'long t = time(nullptr);'
    'int r = rand();'
    'std::random_device rd;'
    '#include <thread>'
    '#include <chrono>'
    '#include "absl/random/random.h"'
    'const char* v = getenv("X");'
  )
  local line
  for line in "${bad[@]}"; do
    printf '%s\n' "$line" > "$tmp/bad.cc"
    if scan "$tmp" > /dev/null 2>&1; then
      echo "self-test: violation not caught: $line" >&2
      return 1
    fi
  done
  echo "core purity self-test: OK (${#bad[@]} violations caught, clean file accepted)"
}

if [[ "${1:-}" == "--self-test" ]]; then
  self_test
else
  scan "${1:-joiner/core}"
fi
