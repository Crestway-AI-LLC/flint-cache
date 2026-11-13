# BUG-0289: a proxy near-cache fill that raced a write served the writer its old value (FIXED)

**Status:** **FIXED 2026-11-13.** Found by the error-handling review's area G
question, "If an invalidation cannot be delivered, is the near-cache entry
dropped rather than served stale?" (`docs/error-handling-review.md`), and
measured on release binaries of branch `b0288` (public main `702bfdd3` plus
BUG-0288, which does not touch the cache).
**Severity:** medium. A tenant that opted into the proxy's near-cache is
promised read-your-own-writes through one proxy (ADR-0005 D6): a write through
the proxy drops that key's entry. With other clients reading the key, the
writer's own read after its write could answer the value before it, for up to
the cache's TTL (5 s by default). Only tenants with the cache on; nothing
stored was wrong.
**Area:** `flint-proxy` (`cache.rs`, and the two places that fill it in
`main.rs`).

## What happens

- **A GET that misses fills the cache with its reply,** whenever that reply
  comes back. A write through the proxy invalidates the key's entry when the
  write's reply comes back.
- **Nothing tied the fill to the invalidations in between.** A GET could read
  the backend before a write applied, and its reply come back after that
  write's invalidation: the write and its reply travel on the write lane, the
  GET on the read lane (ADR-0029), and a large value's reply takes time. The
  old value was then cached after the invalidation that was meant to clear
  it, and served to the writer until it expired.
- **Invalidating a slot after a script, or a namespace after `FLUSHALL`,**
  had the same race, through the same fill (by reading; not measured).

## Measured, 2026-11-13

Release binaries of `b0288`. A control plane, one master and a proxy; tenant
`acme` with the cache on (TTL 5,000 ms). Six connections looped `GET k`; a
writer on its own connection looped `SET k <counter><200 KB>` then `GET k`,
for 15 s, and counted reads that answered an older counter than the one it had
just set:

| | writes | the writer read an older value | cache hits |
|---|---|---|---|
| cache on | 12,676 | **22** (at most 4 writes behind) | 196,629 |
| cache on, again | 14,587 | **28** | 226,013 |
| cache off (`PROXYCACHE 0`), the control | 10,400 | 0 | 0 |

## The fix

**A GET that misses takes a ticket before it goes to the backend, and fills
the cache only if nothing invalidated its key since** (`ProxyCache::fill_ticket`
and `put_filled`). The ticket is the invalidation count of the key's hash
bucket (one of 4,096) and of slot-wide and namespace-wide invalidations, which
a reset carries forward; the fill checks both under the same lock every
invalidation takes. Two keys in one bucket only cost a GET its fill when the
other key is written. Both fills take the ticket at the miss: the
prefetched GET carries it in `Prefetch::InFlight` to its collection, and the
serial GET holds it across its backend call. The ticket-less `put` is now for
tests only.

**Measured after the fix,** three runs as above: 13,305, 15,589 and 14,398
writes, **0** reads older than the writer's own write, and 195,422 to 246,418
cache hits, so the cache still answers about four GETs in five. Held by
`tools/proxy_cache_ryow_drill.sh` (CORE, ports 6627-6629): the same run for
15 s, failing on any stale read, and on a cache that answered nothing. On the
proxy before the fix it failed: `FAIL (BUG-0289): 17 times the writer read
back a value older than the one it had just set`. The unit test
`a_fill_invalidated_since_its_ticket_is_not_cached` holds the cache's half.

## What it does not do

- **A write through another proxy, or straight to a node,** is still seen
  only when the entry expires: that is the contract, and it is unchanged.
- **The drill is a race, run for 15 s.** Before the fix it lost 17 to 28
  times a run; a fix that only narrowed the window could pass a run.
