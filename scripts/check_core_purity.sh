#!/usr/bin/env bash
# Enforces HANDOFF.md invariants 1 and 2: joiner/core/ performs no I/O, reads no
# clocks, has no threads and uses no randomness.
#
# Usage: check_core_purity.sh [core_dir]     scan core_dir (default joiner/core)
#        check_core_purity.sh --self-test     prove the check catches violations
#
# Matching is case-sensitive and covers comments too. Four of the five patterns
# from HANDOFF.md 0.2 are matched literally (so core code must not contain the
# substring `rand`, e.g. no `operand`). The fifth, `time(`, is matched as a
# standalone call (time(, std::time(, ::time( and the other C time functions),
# because the checkpoint proto's own field names generate setters such as
# set_max_imp_time(...). See docs/DECISIONS.md D-004 and D-014.
set -euo pipefail

# Literal substrings (grep -F).
FIXED_PATTERNS=(
  # HANDOFF.md 0.2, verbatim:
  'chrono::system_clock'
  'steady_clock'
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

# HANDOFF.md 0.2's `time(`, as a call to a C time function: not preceded by an
# identifier character, so `set_max_imp_time(` does not match (D-014).
TIME_CALL_PATTERN='(^|[^A-Za-z0-9_])(time|mktime|ctime|gmtime|localtime|difftime|timegm|timelocal|clock|clock_gettime|gettimeofday)(_r|_s)?[[:space:]]*\('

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
  if grep -nE -- "$TIME_CALL_PATTERN" "${files[@]}" /dev/null; then
    echo "core purity: forbidden time function call" >&2
    failed=1
  fi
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

  # Clean code, including protobuf setters whose names end in _time(.
  printf 'int Add(int a, int b) { return a + b; }\nvoid F(Snapshot& s) { s.set_max_imp_time(1); s.set_event_time_ms(2); }\n' > "$tmp/clean.cc"
  if ! scan "$tmp" > /dev/null; then
    echo "self-test: clean file was rejected" >&2
    return 1
  fi
  rm "$tmp/clean.cc"

  local bad=(
    'auto t = std::chrono::system_clock::now();'
    'auto t = std::chrono::steady_clock::now();'
    'long t = time(nullptr);'
    'auto t = std::time(nullptr);'
    'long t = ::time (0);'
    'std::tm* p = localtime_r(&t, &tm);'
    'auto s = mktime(&tm);'
    'clock_gettime(CLOCK_MONOTONIC, &ts);'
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
