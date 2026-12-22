# BUG-0303: a control plane that restarted at an older version pushed nothing (FIXED)

**Status:** **FIXED 2026-12-21.** Found by the error-handling review's area M
sweep (`docs/error-handling-review.md`). Measured on release binaries of
public main `e147eacd`, 2026-12-21.
**Severity:** medium: it needs a control plane that comes back behind its
proxies, and then changes answered `OK`, a revoked tenant among them, do not
reach the edge.
**Area:** the single-node control plane's `CPWATCH`
(`crates/flint-controlplane/src/main.rs`).

## What happens

A proxy subscribes with the last version it applied, and the control plane
pushed only once its own version was higher. A single-node control plane can
come back lower than that: from a registry file restored from a backup, after
versions it had raised without saving (BUG-0302), or after `CPPROMOTED`, which
raises the version without saving it by design. Every change until the version
caught up was then saved, answered `OK`, and pushed to nobody, with nothing
logged.

## Measured, 2026-12-21

Five `CPPROMOTED`, so the proxy had acknowledged version 10 and the file held
5, then a restart:

| after the restart | answered | snapshots pushed since |
|---|---|---|
| `CPDELTENANT t1` | `OK removed t1` | **0** |
| `CPROTATETOKEN t2` | `OK rotated` | **0** |
| four more changes | `OK` | 1, at the last |

## The fix

The single-node control plane starts every subscription with the snapshot as
it stands, whatever version the proxy names. That costs one snapshot for each
time a proxy reconnects. The Raft seats still use the proxy's version: there
the log orders versions, and a follower that is behind must not push its older
view.

`tools/cp_refused_save_drill.sh` (CORE, port 6566) asserts it; on the old
build that section fails, with nothing pushed.
