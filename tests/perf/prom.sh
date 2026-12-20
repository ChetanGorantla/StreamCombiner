# Prometheus text helpers shared by tests/perf/sweep.sh and tests/aws
# (sourced; no side effects).

# counter NAME < metrics: summed over every label set.
counter() {
  awk -v n="$1" 'index($1, n) == 1 && ($1 == n || substr($1, length(n) + 1, 1) == "{") { s += $2 }
    END { printf "%.0f\n", s }'
}

# buckets NAME < metrics: "le count" lines, summed over workers.
buckets() {
  awk -v n="$1_bucket{" 'index($1, n) == 1 && match($1, /le="[^"]*"/) {
      c[substr($1, RSTART + 4, RLENGTH - 5)] += $2 }
    END { for (k in c) print (k == "+Inf" ? 1e18 : k), c[k] }' | sort -g
}

# quantile Q BEFORE AFTER: from two bucket snapshots, the Q quantile of the
# observations between them, interpolated linearly within its bucket.
quantile() {
  join <(sort -k1,1 "$2") <(sort -k1,1 "$3") | awk '{ print $1, $3 - $2 }' | sort -g |
    awk -v q="$1" '{ le[NR] = $1; c[NR] = $2 }
      END {
        total = c[NR]
        if (total <= 0) { print "nan"; exit }
        t = q * total; prev = 0; lo = 0
        for (i = 1; i <= NR; i++) {
          if (c[i] >= t) {
            if (le[i] == 1e18) { print ">" lo; exit }
            printf "%.0f\n", lo + (le[i] - lo) * (t - prev) / (c[i] - prev); exit
          }
          prev = c[i]; lo = le[i]
        }
      }'
}
