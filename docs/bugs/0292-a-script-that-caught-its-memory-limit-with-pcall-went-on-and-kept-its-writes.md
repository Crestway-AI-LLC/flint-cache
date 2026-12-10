# BUG-0292: a script that caught its memory limit with pcall went on and kept its writes (FIXED)

**Status:** **FIXED 2026-12-10.** Found by the error-handling review's area H
question, "Does every path end in one of those two [a discard or a commit],
including a `pcall` that catches a refusal and goes on?"
(`docs/error-handling-review.md`), and measured on a release binary of
branch `b0291` (public main `e2d236d4` plus BUG-0291's startup check; the
script code is main's), `--engine rocks`, 2026-12-10.
**Severity:** low to medium. A script past the memory limit is documented as
stopped with nothing kept (`command-support.md`, ADR-0051), as one past the
time limit is. One whose failed allocation was caught by `pcall`, `xpcall` or
a coroutine went on, and everything it wrote before and after was committed;
the client saw the script's own reply. The node was not at risk: the failed
allocation took no memory, and the time limit still bounds the run. What was
wrong is the all-or-nothing promise, for a script that wraps a big
`string.rep`, `table.concat` or a growing table in `pcall` and treats the
failure as a value.
**Area:** `flint-server` (`script.rs`, the prelude's `pcall`, `xpcall` and
`coroutine.resume` wrappers and the error handler).

## What happens

- **Lua 5.1 lets `pcall`, `xpcall` and `coroutine.resume` catch a failed
  allocation,** and answers it as `false, "not enough memory"` (calling no
  `xpcall` handler for it). `coroutine.wrap` passes it on as a plain error.
- **The prelude's wrappers re-raised only once the time limit had fired**
  (`live`). Nothing marked a failed allocation, so the script took the
  message as a value and ran to its end, and `Outcome::commit` was set.
- **The libraries implemented in Rust already stopped:** a failed allocation
  inside `cjson.decode` or `cmsgpack.unpack` was stopped at the memory limit
  even under `pcall`. Only an allocation by Lua code itself could be caught.

## Measured, 2026-12-10

Each script first ran `redis.call('SET', KEYS[1], 'before')`; the memory
limit was the default 64 MiB.

| what caught `string.rep('x', 100 MiB)` | reply | `KEYS[1]` afterwards |
|---|---|---|
| nothing | `ERR the script ran past Flint's memory limit of 64 MiB …` | absent |
| `pcall` | `ok` (the script's own reply) | `before`, and a second key the script wrote after catching it |
| `xpcall` | `ok` | `false not enough memory` (written after catching it) |
| `coroutine.resume` | `false` | `not enough memory` (written after catching it) |
| `pcall(coroutine.wrap(...))` | `false` | `not enough memory` (written after catching it) |
| `pcall(cjson.decode, …)` of a 4.5 MB array of empty arrays | `ERR … memory limit of 64 MiB …` | absent |

Fourteen commands that write one key from another (`SMOVE`, `LMOVE`,
`RPOPLPUSH`, `BLMOVE`, `ZUNIONSTORE`, `ZINTERSTORE`, `SUNIONSTORE`,
`SDIFFSTORE`, `BITOP`, `PFMERGE`, `ZRANGESTORE`, `GEOSEARCHSTORE`, `COPY` and
`RENAME`), and `HINCRBY` on a non-integer field of a key with a TTL, were also
run with one key of the wrong type, to see if any wrote half its effect and
then answered an error, which a `pcall` in a script would then commit. None
did: each refused before writing, or (the `STORE` forms, `COPY` without
`REPLACE`) did what Valkey does.

## The fix

**A caught failed allocation stops the script at the memory limit, as an
uncaught one does.** The `pcall`, `xpcall` and `coroutine.resume` wrappers
look at what they caught. Lua's message for a failed allocation, alone or
after the line `coroutine.wrap` adds, marks the call (`Engine::oom`) and is
raised again. From then on every wrapper re-raises and the instruction hook
stops the script, as after the time limit. The error handler marks it too,
for an uncaught `coroutine.wrap` that passed one on. The reply is the
memory-limit error, nothing the script wrote is kept, and the Lua state is
dropped rather than reused.

**Measured after the fix** by `a_script_is_stopped_at_its_limits_and_keeps_nothing`,
which now runs eight forms (uncaught; `pcall` of `string.rep` directly and of
a function; `xpcall`; `coroutine.resume`; `coroutine.wrap` under `pcall`,
uncaught, and one function further in; `pcall` of `pcall`). Each answers the
memory-limit error and keeps no write. A script that catches its own
`error('mine', 0)` still keeps its writes. On the code before the fix the
test fails at its second form.

## What it does not do

- **A script's own error whose text is `not enough memory`,** or ends with
  `: not enough memory`, is stopped the same way when caught. Lua gives the
  script no way to tell the two apart, and the wrapper cannot either. Being
  stopped with nothing kept is the safe side of that confusion.
- **The time and memory limits are still per call,** not per seat. Many
  scripts each under 64 MiB are the seat's memory budget's concern, as any
  command's buffers are.
