#!/usr/bin/env bash
# Formal TTL check for layer1-cache-connector.
#   verify.sh check     run the five checks against the real code (about 15 s)
#   verify.sh mutants   break the code on purpose, once per mutant, and confirm each break is caught
#   verify.sh drift     list covered files that changed since the sync commit
# check and mutants never edit the repo: they reach the packages through `go test -overlay`.
# Check 1, the memcached ttl check, lives in the layer2-cache-connector module.
set -u
SKILL="$(cd "$(dirname "$0")/.." && pwd)"
REPO="$(cd "$SKILL/../../.." && pwd)"
SYNC="$(sed -n 's/^sync-commit: //p' "$SKILL/SKILL.md" | head -1)"
COVERED="inmemory/client.go inmemory/options.go inmemory/janitor.go inmemory/entry.go inmemory/entry_size.go inmemory/limiter.go inmemory/limited_set.go inmemory/ranking.go inmemory/evictor.go inmemory/adapter.go inmemory/factory.go inmemory/internal/core/entry.go inmemory/internal/core/list.go inmemory/internal/evict/fifo/evict_fifo.go inmemory/internal/evict/lru/evict_lru.go inmemory/internal/evict/clock/evict_clock.go inmemory/internal/evict/sieve/evict_sieve.go inmemory/internal/evict/lfu/evict_lfu.go inmemory/internal/evict/lfu/evict_lfu_aging.go inmemory/internal/evict/slru/evict_slru.go inmemory/internal/evict/twoQ/evict_2q.go inmemory/internal/evict/s3fifo/evict_s3fifo.go inmemory/internal/evict/arc/evict_arc.go inmemory/internal/evict/ghost/evict_ghost.go"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
cd "$REPO"

overlay() { # overlay <out.json> [<repo-relative real file> <replacement>]
  out=$1; shift
  {
    printf '{"Replace":{"%s":"%s","%s":"%s","%s":"%s","%s":"%s"' \
      "$REPO/inmemory/zz_formal_test.go" "$SKILL/checks/inmemory/lifetime_test.go" \
      "$REPO/inmemory/zz_formal_cleanup_test.go" "$SKILL/checks/inmemory/cleanup_test.go" \
      "$REPO/inmemory/zz_formal_concurrent_test.go" "$SKILL/checks/inmemory/concurrent_test.go" \
      "$REPO/inmemory/zz_formal_limited_test.go" "$SKILL/checks/inmemory/limited_test.go"
    [ $# -eq 2 ] && printf ',"%s":"%s"' "$REPO/$1" "$2"
    printf '}}'
  } > "$out"
}

run() { # run <overlay.json> [packages]: every check, then check 5, which is built only under -race. PATTERN narrows the plain run.
  pkgs=${2:-./inmemory}
  go test -count=1 -overlay "$1" -run "${PATTERN:-TestFormal}" $pkgs || return 1
  case " $pkgs " in
    *" ./inmemory "*) go test -race -count=1 -overlay "$1" -run 'TestFormalConcurrent' ./inmemory ;;
  esac
}

drift() {
  if [ -z "$SYNC" ]; then echo "no sync-commit in SKILL.md"; return 1; fi
  for f in $COVERED; do
    [ -f "$f" ] || { echo "STALE COVERED list: $f does not exist, update scripts/verify.sh"; return 1; }
  done
  changed=$(git diff --name-only "$SYNC" -- $COVERED)
  if [ -n "$changed" ]; then
    echo "DRIFT: covered files changed since $SYNC, re-read the coverage record before trusting a pass:"
    echo "$changed"
    return 1
  fi
  echo "no drift: covered files are unchanged since $SYNC"
}

mutate() { # mutate <name> <file> <perl -0 expression>; the checks always run in ./inmemory, whichever package the file is in; prints whether the checks caught it. With UNIT=<-run pattern> set, the repo's own unit tests are the judge, for a break the 2-key checks cannot see, in ./inmemory or in the package UNITPKG names
  name=$1 file=$2 expr=$3
  perl -0pe "$expr" "$file" > "$WORK/mutant.go"
  if cmp -s "$file" "$WORK/mutant.go"; then echo "STALE  $name: the pattern no longer matches $file, update scripts/verify.sh"; return 2; fi
  if [ -n "${UNIT:-}" ]; then
    printf '{"Replace":{"%s":"%s"}}' "$REPO/$file" "$WORK/mutant.go" > "$WORK/m.json"
    pass() { go test -count=1 -overlay "$WORK/m.json" -run "$UNIT" "${UNITPKG:-./inmemory}"; }
  else
    overlay "$WORK/m.json" "$file" "$WORK/mutant.go"
    pass() { run "$WORK/m.json"; }
  fi
  if pass > "$WORK/m.out" 2>&1; then echo "MISSED $name"; return 1; fi
  if grep -q 'build failed\|setup failed' "$WORK/m.out"; then echo "BROKEN $name: mutant did not compile"; return 2; fi
  echo "CAUGHT $name: $(grep -E 'zz_formal[a-z_]*_test\.go:[0-9]+:|^panic:|^fatal error:|WARNING: DATA RACE|^--- FAIL' "$WORK/m.out" | grep -v 'checked ' | head -1 | sed -E 's/^ *zz_formal[a-z_]*_test.go:[0-9]*: //' | cut -c1-160)"
}

case "${1:-}" in
  check)
    drift || true
    overlay "$WORK/o.json"
    run "$WORK/o.json" ;;
  mutants)
    bad=0
    mutate "inmemory: entry lives one tick past its deadline"   inmemory/internal/core/entry.go  's/!now\.Before\(e\.Expires\)/now.After(e.Expires)/' || bad=1
    mutate "inmemory: sweep deletes live entries"               inmemory/janitor.go 's/if e\.Expired\(now\) \{/if e.Expired(now) || !e.Expires.IsZero() {/' || bad=1
    mutate "inmemory: negative ttl expires at once"             inmemory/client.go  's/if ttl > 0 \{/if ttl != 0 {/'               || bad=1
    mutate "inmemory: non-positive cleanup interval accepted (the #19 regression)" inmemory/options.go 's/if d > 0 \{/if true {/' || bad=1
    mutate "inmemory: default cleanup interval is zero"         inmemory/client.go  's/interval: time\.Minute,/interval: 0,/'      || bad=1
    mutate "inmemory: janitor never sweeps"                     inmemory/janitor.go 's/(case <-t\.C:\n\t\t\t)c\.sweep\(\)/${1}_ = c/' || bad=1
    mutate "inmemory: Close does not stop the janitor"          inmemory/client.go  's/close\(c\.stop\)/_ = c.stop/'              || bad=1
    mutate "inmemory: Close returns before the janitor has stopped (<-c.done removed)" inmemory/client.go 's/\t<-c\.done\n//' || bad=1
    mutate "inmemory: Close can close the stop channel twice (stopOnce removed)" inmemory/client.go 's/c\.stopOnce\.Do\(func\(\) \{ close\(c\.stop\) \}\)/close(c.stop)/' || bad=1
    mutate "inmemory: sweep takes only a read lock (a data race with Get)" inmemory/janitor.go 's/(func \(c \*Client\) sweep\(\) \{\n\tnow := c\.now\(\)\n\t)c\.mu\.Lock\(\)\n\tdefer c\.mu\.Unlock\(\)/${1}c.mu.RLock()\n\tdefer c.mu.RUnlock()/' || bad=1
    mutate "inmemory: sweep never deletes"                     inmemory/janitor.go 's/if e\.Expired\(now\) \{/if e.Expired(now) \&\& false {/'        || bad=1
    mutate "inmemory: Get checks expiry only on entries that have no ttl"   inmemory/client.go  's/!e\.Expires\.IsZero\(\) && e\.Expired\(c\.now\(\)\)/e.Expires.IsZero() \&\& e.Expired(c.now())/' || bad=1
    # the limited write path: only check 6 can see these, so only it runs
    export PATTERN=TestFormalLimited
    mutate "limited: a write stores a zero deadline, so a ttl never ends"   inmemory/limited_set.go 's/e\.Value, e\.Expires, e\.Size = value, expires, size/e.Value, e.Expires, e.Size = value, time.Time{}, size/' || bad=1
    mutate "limited: expired keys are not reclaimed before a write is rejected" inmemory/limited_set.go 's/if v == nil && c\.reclaimExpired\(now, e\) \{/if false \&\& c.reclaimExpired(now, e) {/' || bad=1
    mutate "limited: an earlier deadline does not lower the reclaim bound"  inmemory/limited_set.go 's/if has && expires\.Before\(l\.nextExpiry\) \{/if false {/' || bad=1
    mutate "limited: an entry that exactly fits is rejected"               inmemory/limited_set.go 's/for l\.used-old\+size > l\.max \{/for l.used-old+size >= l.max {/' || bad=1
    mutate "limited: an overwrite forgets the old size, so the count drifts" inmemory/limited_set.go 's/l\.used \+= size - old/l.used += size/' || bad=1
    mutate "limited: a volatile policy may evict a key that has no ttl"      inmemory/ranking.go 's/if !l\.spec\.Evictable\(false\) \{/if false {/' || bad=1
    # the local policies behind the evictor seam: with 2 keys only these break rules every order shares
    mutate "local: a key that leaves the cache is not removed from the policy" inmemory/limiter.go 's/\tif l\.ev != nil \{\n\t\tl\.ev\.Remove\(e\)\n\t\}\n//' || bad=1
    mutate "local: a write may evict the key it is replacing"                inmemory/internal/evict/fifo/evict_fifo.go 's/return f\.Q\.OldestExcept\(keep\)/return f.Q.Back/' || bad=1
    mutate "local: the sieve hand evicts a key it was told to keep"          inmemory/internal/evict/sieve/evict_sieve.go 's/if e != keep \{/if true {/' || bad=1
    mutate "local: lfu evicts the key it is replacing"                       inmemory/internal/evict/lfu/evict_lfu.go 's/if v := b\.Q\.OldestExcept\(keep\); v != nil \{/if v := b.Q.Back; v != nil {/' || bad=1
    mutate "local: arc may evict the key it is replacing"                    inmemory/internal/evict/arc/evict_arc.go 's/\} else \{\n\t\tif v = a\.t2\.OldestExcept\(keep\); v == nil \{/} else {\n\t\tif v = a.t2.Back; v == nil {/' || bad=1
    mutate "local: s3-fifo may evict the key it is replacing"                inmemory/internal/evict/s3fifo/evict_s3fifo.go 's/t := s\.small\.OldestExcept\(keep\)/t := s.small.Back/' || bad=1
    # lfu-aging: check 6 starts its write counter just below the interval, so these run through age()
    mutate "local: lfu-aging drops the keys of a list it merges"             inmemory/internal/evict/lfu/evict_lfu_aging.go 's/kept\.Q\.Prepend\(&b\.Q\)/_ = kept/' || bad=1
    mutate "local: lfu-aging joins a list without a link to the one it joined (b.Into = kept removed)" inmemory/internal/evict/lfu/evict_lfu_aging.go 's/\t\t\tb\.Into = kept\n//' || bad=1
    mutate "local: lfu-aging does not move a key to its new list on a hit (e.Bucket = nb removed)"     inmemory/internal/evict/lfu/evict_lfu_aging.go 's/\te\.Bucket = nb\n//' || bad=1
    # with 2 keys and one aging per sequence a link chain is never longer than one, and a chain shared by two
    # keys needs 3 keys, so check 6 cannot see these two. Only the repo's unit tests judge them.
    export UNIT='LFUAging|LocalPolic'
    mutate "unit: lfu-aging breaks the path compression of a link chain (b.Into = nil)" inmemory/internal/evict/lfu/evict_lfu_aging.go 's/\t\tb\.Into = root\n/\t\tb.Into = nil\n/' || bad=1
    mutate "unit: lfu-aging does not put an aged list back in its index"    inmemory/internal/evict/lfu/evict_lfu_aging.go 's/\t\t\ta\.Buckets\[freq\] = b\n//' || bad=1
    # the books of slru, 2q, s3-fifo and arc are private to their packages, so the tests in those packages judge these
    # breaks (TestBooksUnderRandomOperations). Check 6 cannot see them: none changes which writes fit or which key survives
    export UNIT='Books'
    UNITPKG=./inmemory/internal/evict/slru mutate "unit: slru forgets the size of a protected key it removes" inmemory/internal/evict/slru/evict_slru.go 's/(s\.prot\.Remove\(e\)\n)\t\ts\.ProtSize -= e\.Size\n/${1}/' || bad=1
    UNITPKG=./inmemory/internal/evict/twoQ mutate "unit: 2q ignores an overwrite that changes the size of a key in A1in" inmemory/internal/evict/twoQ/evict_2q.go 's/\t\tq\.inSize \+= delta\n//' || bad=1
    UNITPKG=./inmemory/internal/evict/s3fifo mutate "unit: s3-fifo lets a count grow past its maximum" inmemory/internal/evict/s3fifo/evict_s3fifo.go 's/if f >= maxFreq \|\| e\.Freq\.CompareAndSwap\(f, f\+1\) \{/if e.Freq.CompareAndSwap(f, f+1) {/' || bad=1
    UNITPKG=./inmemory/internal/evict/arc mutate "unit: arc leaves a ghost in B2 when its key is live again" inmemory/internal/evict/arc/evict_arc.go 's/_, g2 := a\.B2\.Take\(e\.Key\)/_, g2 := a.B2.Size(e.Key)/' || bad=1
    export UNIT='Queue'
    UNITPKG=./inmemory/internal/evict/ghost mutate "unit: a ghost pushed twice stays in the list twice" inmemory/internal/evict/ghost/evict_ghost.go 's/\t\tg\.l\.Remove\(el\)\n(\t\}\n\tg\.m\[key\])/\t\t_ = el\n${1}/' || bad=1
    exit $bad ;;
  drift) drift ;;
  *) sed -n 2,7p "$0"; exit 2 ;;
esac
