# BUG-0302: a change the control plane could not save stayed live (FIXED)

**Status:** **FIXED 2026-12-21.** Found by the error-handling review's area M
sweep (`docs/error-handling-review.md`). Measured on release binaries of
public main `e147eacd`, 2026-12-21.
**Severity:** high while it lasts: the caller was told the change failed, and
the fleet ran with it until the control plane restarted, which undid it.
**Area:** the single-node control plane (`State::commit` in
`crates/flint-controlplane/src/state.rs`, and every mutating verb in
`main.rs`). A Raft control plane applies only what its log has stored.

## What happens

Each verb changed the registry in memory, then called `commit()`, which raised
the version and wrote the file. When the write failed (a full disk, a file
system gone read-only), the verb answered `ERR persist: ..` and left the
change and the raised version in memory. The verb does not wake the watches
on that path, but each looks at the version every 500 ms, so the change went
out to every proxy anyway. `commit()`'s own comment said that a version not
persisted "can never be observed by a subscriber".

## Measured, 2026-12-21

One control plane and one subscriber, with the state directory not writable:

| verb | answered | pushed to the proxy |
|---|---|---|
| `CPDELTENANT t1` | `ERR persist` | after 0.48 s: the tenant is locked out |
| `CPDELTENANT t1` again | `ERR no such tenant` | |
| `CPADDPROXY p2:1` | `ERR persist` | (the view for this proxy is the same) |
| `CPADDPROXY p2:1` again | **`OK`**, and nothing saved | |
| `CPSETSLOT ns2 5 1` | `ERR persist` | after 0.16 s: the slot is routed to pair 1 |
| `CPROTATETOKEN`, `CPADMINROTATE` | `ERR persist` | after 0.47 s and 0.25 s: the new digests |
| `CPFENCE b:1` | `ERR persist` | after 0.06 s: the promotion hint, while the lease stayed with `a:1` |

The file never changed. After a restart the deleted tenant was back, and the
second proxy and the moved slot were gone.

## The fix

`commit()` takes the mutation, makes it on a copy, saves the copy, and only
then makes the copy the registry. A refused save changes nothing, raises no
version and is pushed to nobody, and a retry is refused again. The control
plane logs that saves are failing, at most once a minute.

`tools/cp_refused_save_drill.sh` (CORE, port 6566) asserts it, and that the
same change is taken once saves work. On the old build it fails at the second
`CPDELTENANT`.
