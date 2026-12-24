# Magnet download lifecycle

TLC v1.8.0 explored **213,472 distinct states** from 16 initial states and exhausted the queue at depth 52. It generated 1,184,078 states including repeats and found no deadlocks, invariant violations, or temporal property violations.

[MagnetLifecycle.tla](MagnetLifecycle.tla) models a magnet and a torrent file with the same info hash in one Tessera state directory. The input slots are reusable after a worker exits, so a sequence can include stop, release, restart, and reuse of a persisted metainfo cache. The jobs can interleave with one attached viewer. TLC checked the properties in [MagnetLifecycle.cfg](MagnetLifecycle.cfg).

| Tessera path | Checked behavior |
| --- | --- |
| [Desktop request and dispatch](../src/desktop.rs) | A cancelled picker does not dispatch, acknowledge, open output, or change shared download state. |
| [Child startup and contention](../src/main.rs) | At most one worker holds the per-hash lock. A magnet's resolving ACK requires publication of its status and listener while it holds the lock, before it opens output. A detached duplicate can acknowledge an active snapshot after connecting to a listener, without becoming an owner or modifying persistent state. |
| [Magnet cache](../src/protocol/magnet_cache.rs) and [download task](../src/protocol/download_task.rs) | A usable verified cache can resolve a magnet without a fetch. A corrupt cache is never accepted. Output opens only after metadata verification and under the lock. Stopping or failing in metadata resolution preserves the checkpoint and cache. |
| [Owning dashboard](../src/main.rs), [attached dashboard](../src/attach.rs), and [control socket](../src/protocol/control.rs) | Attached Esc disconnects the viewer without setting the worker's stop flag. Owner Esc and explicit stop set the flag. A stop that has reached the worker eventually releases the lock under the model's cleanup fairness assumptions. |

## Run the model

From the repository root with Java 17, curl and sha1sum available, run the following.

~~~sh
tlc_dir=$(mktemp -d)
curl -fsSL https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar \
  -o "$tlc_dir/tla2tools.jar"
printf '%s  %s\n' 1c51072ec63f25eeb1fc23c2b069f960c8f5b225 \
  "$tlc_dir/tla2tools.jar" | sha1sum -c -
java -XX:+UseParallelGC -Xmx2g -cp "$tlc_dir/tla2tools.jar" tlc2.TLC \
  -workers 2 -metadir "$tlc_dir/states" -noGenerateSpecTE \
  verification/MagnetLifecycle.tla
~~~

To reproduce a counterexample, remove the lock-availability guard from a temporary copy of the model and run TLC again using the same jar.

~~~sh
sed '/^Acquire(r) ==$/,/^$/ { / leases = {}$/d; }' \
  verification/MagnetLifecycle.tla > "$tlc_dir/MagnetLifecycle.tla"
cp verification/MagnetLifecycle.cfg "$tlc_dir/"
(
  cd "$tlc_dir" &&
    java -XX:+UseParallelGC -Xmx2g -cp tla2tools.jar tlc2.TLC \
      -noGenerateSpecTE MagnetLifecycle.tla
)
~~~

TLC reported a five-state trace in which both requests acquired the lock, violating OneOwner. Other temporary mutations produced SafeSideEffects counterexamples when the magnet ACK preceded listen and status publication, when a corrupt cache was accepted, and when attached Esc sent stop. Reachability checks also found early ACK before output, duplicate ACK while the magnet still owned the lock, status reads that aged across connection, corrupt-cache fallback to verified peer metainfo, and reopen from a cache after stopping with a partial checkpoint.

## Scope

The model abstracts PID, paths, bytes and wall-clock time. Metainfo verification is a boundary between untrusted input and accepted metadata. Atomic lock acquisition and checkpoint persistence are assumptions at this level. The checker covers valid request identities, compatible saved output, successful startup filesystem operations, and a single attached viewer. Disk and process crashes, packet handling, actual hash computation, and filesystem identity checks are beyond this abstraction. The Rust tests exercise the implementation independently.

A status read and a socket connection are separate steps. A duplicate startup ACK can carry a snapshot taken before the active phase changed or the listener changed owners. Stop has priority while the worker polls for magnet metainfo. After acceptance, preparation runs on a blocking thread while the worker refreshes the resolving status. Recheck observes stop requests between bounded reads, preserves the previous checkpoint until verification succeeds, and drains before releasing the lock. A racing stop may still occur after an output is opened or final publication begins. The model treats preparation as a single abstract step and the stop property assumes weak fairness for ACK, preparation, finalization, and release when those actions are enabled. Peers may fail to provide metadata or data, and the model makes no download completion guarantee.
