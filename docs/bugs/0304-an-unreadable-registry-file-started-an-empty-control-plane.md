# BUG-0304: an unreadable registry file started an empty control plane (FIXED)

**Status:** **FIXED 2026-12-21.** Found by the error-handling review's area M
sweep (`docs/error-handling-review.md`). Measured on release binaries of
public main `e147eacd`, 2026-12-21.
**Severity:** critical, and rare: one damaged byte in the registry file
removes every tenant and pair from every proxy at the next restart, and the
next change writes that over the file.
**Area:** the single-node control plane (`State::load_or_new` in
`crates/flint-controlplane/src/state.rs`).

## What happens

`load_or_new` took any failure to read the file for "no file yet", which is a
new control plane with an empty registry. That is right only for a file that
is not there. It also covered a file it may not open, a disk that cannot read
it, and one byte that is not UTF-8, since the file is read as text. JSON that
does not parse was refused already, but only when the first character was `{`:
any other start went to the reader of the old line format, which skips lines
it does not know, so a damaged first byte loaded as empty too.

The Raft store refuses all of these since BUG-0191, and its comment said the
single-node loader did as well.

## Measured, 2026-12-21

A registry of one pair, one proxy and two tenants (727 bytes), the control
plane restarted:

| the file | the control plane | after the next change |
|---|---|---|
| mode 000 | starts, no tenants, and pushes no pairs and no tenants | the file is 197 bytes: the registry is gone |
| one byte set to 0xff | the same | the same |

## The fix

Only a missing file is a new control plane (and an empty one, which holds
nothing to lose). Anything else that cannot be read, is not UTF-8, or starts
like neither format stops the control plane with the file named and left as it
is, as JSON that does not parse already did. The proxies go on serving from
their last snapshot while it is down.

`tools/cp_refused_save_drill.sh` (CORE, port 6566) asserts it for a damaged
byte and a damaged first byte; on the old build that section fails, with the
control plane serving no tenants. A unit test adds a file of zeros and a path
that cannot be read.

## What it costs

A control plane with a damaged registry now stays down until someone restores
the file, where before it came up. `flintctl` reports it as not up, and its
log says why.
