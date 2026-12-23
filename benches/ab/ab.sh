#!/usr/bin/env bash
# events-io's A/B measuring method (dev/PLAN-0.7.md section 3, D-079): two
# builds of a bench binary, run alternately in one job, pinned, the order
# turning each round; three repeats; a repeat whose baseline drifts is void
# and runs again, at most twice; then the report.
#
#   benches/ab/ab.sh OLD_BENCH_BINARY NEW_BENCH_BINARY
#
# Settings, from the environment:
#   OUT       where the logs and the report go (required; keep it off the
#             build disk's target directories)
#   ONLY      the cases to run, as EVENTS_IO_BENCH_ONLY (default b3,b4)
#   ROUNDS    rounds per repeat (default 9)
#   REPEATS   repeats (default 3)
#   BASELINE  the metric whose old-build median judges a repeat, any part of
#             its name (default "1 emitter(s)", B-3's one-emitter rate)
#   QUIET     a quiet machine's figure for BASELINE (optional; without it
#             only the spread between repeats is judged)
#   CORES     Windows: an affinity mask (default 0x3, logical processors 0
#             and 1, one physical core); Linux: a CPU list for taskset
#             (default 0,1)
#   NICE      Linux only: the nice level (default 0; negative needs root)
#   WAIT      minutes to wait before each repeat for other cargo or rustc
#             processes to finish (default 30); the count left is logged
#   FLUSH     a device-flush metric, any part of its name (for example
#             "16 emitters | device flush p50", B-8's): a round where a run
#             printed a flush more than RATIO times the reference ran on a
#             slowed disk and runs again, at most twice; the rerun replaces
#             it. When more than half the rounds are slow, nothing reruns and
#             the result does not count (optional)
#   RATIO     for FLUSH (default 1.5)
#   FLUSH_QUIET  a quiet disk's figure for FLUSH, in microseconds: the
#             reference (without it, the median of every run, which a disk
#             slowed for the whole job moves with it)
#   BUDGET    percent: the report exits 1 when a metric got worse by more
#   MEMCAP_GB a run whose private memory passes this many GiB is killed and
#             counted as a crash (default 16), so an older build that keeps
#             every event in memory never fills the machine
#
# Exit codes: 0 the result counts; 1 over BUDGET; 2 a tool failed; 3 void
# repeats or slowed-disk rounds remain; 4 a run crashed or printed a figure
# only one build printed, so the result does not count.
#
# Build the binaries first, each in its own target directory, for example
# `cargo bench --bench engine --no-run` in two checkouts; the path cargo
# prints after "Executable" is the binary.
set -u
here=$(cd "$(dirname "$0")" && pwd)
old=${1:?old bench binary}
new=${2:?new bench binary}
: "${OUT:?set OUT to a directory for the logs}"
ONLY=${ONLY:-b3,b4}
ROUNDS=${ROUNDS:-9}
REPEATS=${REPEATS:-3}
BASELINE=${BASELINE:-1 emitter(s)}
WAIT=${WAIT:-30}
MEMCAP_GB=${MEMCAP_GB:-16}
mkdir -p "$OUT"

case "$(uname -s)" in
  MINGW* | MSYS* | CYGWIN*) os=windows; CORES=${CORES:-0x3} ;;
  *) os=linux; CORES=${CORES:-0,1} ;;
esac

# The analysis program, built once; cargo prints where its binary is.
ab_bin=$(cd "$here" && cargo build -q --release --message-format=json |
  sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1 | sed 's#\\\\#/#g')
[ -n "$ab_bin" ] && [ -f "$ab_bin" ] || { echo "ab.sh: could not build the analysis program" >&2; exit 2; }

load() {
  if [ $os = windows ]; then
    powershell -NoProfile -Command "[math]::Round(((Get-Counter '\Processor(_Total)\% Processor Time' -SampleInterval 2 -MaxSamples 3).CounterSamples | Measure-Object CookedValue -Average).Average)" 2>/dev/null | tr -d '\r' | sed 's/$/% busy/'
  else
    cut -d' ' -f1-3 /proc/loadavg | sed 's/^/load average /'
  fi
}

busy() {
  if [ $os = windows ]; then
    powershell -NoProfile -Command "@(Get-Process | Where-Object { \$_.Name -match '^(cargo|rustc)$' }).Count" 2>/dev/null | tr -d '\r'
  else
    pgrep -c -x 'cargo|rustc' || true
  fi
}

# Windows: kills the run of program $1, at Windows path $2, by its process id
# once its private memory passes MEMCAP_GB, and says so in file $3. Looks
# once a second; ends when the run has ended, or after 60 s if it never
# started.
watch_memory() {
  local name cap
  name=$(basename "$1" .exe)
  shift
  cap=$((MEMCAP_GB * 1024 * 1024 * 1024))
  powershell -NoProfile -Command "
    \$seen = \$false; \$t0 = Get-Date
    while (\$true) {
      \$p = @(Get-Process -Name '$name' -ErrorAction SilentlyContinue | Where-Object { \$_.Path -eq '$1' })
      if (\$p.Count -eq 0) { if (\$seen -or ((Get-Date) - \$t0).TotalSeconds -gt 60) { exit 0 } }
      else {
        \$seen = \$true
        foreach (\$q in \$p) {
          if (\$q.PrivateMemorySize64 -gt $cap) {
            Stop-Process -Id \$q.Id -Force
            Set-Content -Path '$2' -Value (\$q.PrivateMemorySize64)
          }
        }
      }
      Start-Sleep -Milliseconds 1000
    }" >/dev/null 2>&1
}

# One build, one round: its bench lines under a marker. A run that exits
# with an error, or is killed past the memory cap, gets a "== crash" line,
# with the last lines it printed, and the report then says the result does
# not count.
run_one() {
  echo "== $1 round $3"
  local out code killed="$OUT/.killed"
  rm -f "$killed"
  if [ $os = windows ]; then
    local w wd
    w=$(cygpath -w "$2" 2>/dev/null || echo "$2" | sed 's#/#\\#g')
    watch_memory "$2" "$w" "$(cygpath -w "$killed" 2>/dev/null || echo "$killed")" &
    wd=$!
    # `start /wait` alone returns 0 whatever the program returned; the
    # program's own code is ERRORLEVEL after it, read late (`!`, with /v:on).
    out=$(EVENTS_IO_BENCH_ONLY=$ONLY cmd //v:on //c "start /high /affinity $CORES /wait /b $w --bench & exit !ERRORLEVEL!" 2>&1)
    code=$?
    wait "$wd"
  else
    out=$(EVENTS_IO_BENCH_ONLY=$ONLY nice -n "${NICE:-0}" taskset -c "$CORES" \
      bash -c 'ulimit -v "$1" && exec "$2" --bench' _ $((MEMCAP_GB * 1024 * 1024)) "$2" 2>&1)
    code=$?
  fi
  printf '%s\n' "$out" | grep -E '^[A-Z]-[0-9]+ '
  if [ -f "$killed" ]; then
    echo "== crash $1 round $3: killed past the memory cap of $MEMCAP_GB GiB ($(tr -d '\r' < "$killed") bytes)"
    [ "$code" = 0 ] && code=137
  elif [ $code != 0 ]; then
    echo "== crash $1 round $3: exit $code"
  fi
  if [ $code != 0 ]; then
    printf '%s\n' "$out" | grep -vE '^[A-Z]-[0-9]+ ' | tail -n 5 | sed 's/^/== crash output: /'
  fi
}

# One repeat into $OUT/repeat-$1.log.
repeat() {
  local log="$OUT/repeat-$1.log" t0=$SECONDS
  while [ "$(busy)" != "0" ] && [ $((SECONDS - t0)) -lt $((WAIT * 60)) ]; do sleep 30; done
  {
    echo "old=$old new=$new only=$ONLY cores=$CORES"
    echo "== repeat $1 start $(date -u +%Y-%m-%dT%H:%MZ), $(load), other cargo or rustc processes: $(busy)"
    for i in $(seq 1 "$ROUNDS"); do
      if [ $((i % 2)) = 1 ]; then run_one old "$old" "$i"; run_one new "$new" "$i"
      else run_one new "$new" "$i"; run_one old "$old" "$i"; fi
    done
    echo "== repeat $1 end $(date -u +%Y-%m-%dT%H:%MZ), $(load)"
  } > "$log"
  grep '^== repeat' "$log"
}

live=()
for r in $(seq 1 "$REPEATS"); do repeat "$r"; live+=("$OUT/repeat-$r.log"); done

next=$REPEATS
for rerun in 1 2 3; do
  args=(baseline --metric "$BASELINE")
  [ -n "${QUIET:-}" ] && args+=(--quiet "$QUIET")
  out=$("$ab_bin" "${args[@]}" "${live[@]}"); code=$?
  echo "$out"
  [ $code = 0 ] && break
  [ $code != 3 ] && { echo "ab.sh: the baseline check failed" >&2; exit 2; }
  [ "$rerun" = 3 ] && { echo "== void repeats remain after two reruns: the result does not count"; exit 3; }
  at=$(echo "$out" | sed -n 's/^void: //p' | awk '{print $1}')
  next=$((next + 1))
  echo "== ${live[$((at - 1))]} is void; repeat $next runs in its place"
  repeat "$next"
  live[$((at - 1))]="$OUT/repeat-$next.log"
done

# A round run on a slowed disk runs again, in its own order, appended to its
# log: the analysis reads the last run of a round.
if [ -n "${FLUSH:-}" ]; then
  for pass in 1 2 3; do
    fargs=(flush --metric "$FLUSH" --ratio "${RATIO:-1.5}")
    [ -n "${FLUSH_QUIET:-}" ] && fargs+=(--quiet "$FLUSH_QUIET")
    out=$("$ab_bin" "${fargs[@]}" "${live[@]}"); code=$?
    echo "$out"
    [ $code = 0 ] && break
    [ $code != 3 ] && { echo "ab.sh: the flush check failed" >&2; exit 2; }
    slow=$(echo "$out" | grep -c '^slow: ')
    if [ $((2 * slow)) -gt $((ROUNDS * ${#live[@]})) ]; then
      echo "== $slow of $((ROUNDS * ${#live[@]})) rounds ran on a slowed disk: the result does not count"; exit 3
    fi
    [ "$pass" = 3 ] && { echo "== rounds on a slowed disk remain after two reruns: the result does not count"; exit 3; }
    while read -r at i; do
      log=${live[$((at - 1))]}
      echo "== $log round $i ran on a slowed disk; it runs again"
      {
        echo "== rerun of round $i $(date -u +%Y-%m-%dT%H:%MZ), $(load)"
        if [ $((i % 2)) = 1 ]; then run_one old "$old" "$i"; run_one new "$new" "$i"
        else run_one new "$new" "$i"; run_one old "$old" "$i"; fi
      } >> "$log"
    done < <(echo "$out" | sed -n 's/^slow: //p')
  done
fi

args=(report)
[ -n "${BUDGET:-}" ] && args+=(--budget "$BUDGET")
{
  "$ab_bin" "${args[@]}" "${live[@]}"; code=$?
  # Every round that ran on a slowed disk and ran again, stated with the
  # result (PLAN-0.7 section 3).
  void=$(cat "${live[@]}" | grep -c '^== rerun of round')
  echo "void rounds (slowed disk, run again): $void of $((ROUNDS * ${#live[@]}))"
  [ $code = 4 ] && echo "== a run crashed or stopped before printing a figure: the result does not count"
  exit $code
} | tee "$OUT/report.txt"
exit "${PIPESTATUS[0]}"
