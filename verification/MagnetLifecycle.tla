-------------------------- MODULE MagnetLifecycle --------------------------
EXTENDS FiniteSets, Naturals

Magnet == "magnet"
Torrent == "torrent"
Requests == {Magnet, Torrent}
NoViewer == "none"
CacheStates == {"missing", "corrupt", "verified", "trackerless"}
Checkpoints == {"none", "empty", "partial", "complete"}
ResolutionStates == {"none", "resolving", "stopped", "failed"}
Phases == {"idle", "picker", "cancelled", "dispatched", "duplicate",
           "pending", "contended", "sawResolving", "sawActive", "locked",
           "resolving", "fetching", "verified",
           "prepared", "ready", "terminal", "released"}
Outcomes == {"none", "stopped", "failed", "completed"}
Acks == {"none", "resolving", "ready", "complete",
         "alreadyResolving", "alreadyActive"}
Metadata == {"none", "torrent", "cache", "peer"}
Trackers(r) == IF r = Magnet THEN {"supported", "absent", "unsupported"}
               ELSE {"file", "trackerless"}

VARIABLES job, leases, listeners, viewer, viewerStopping, cache, checkpoint,
          resolution

vars == <<job, leases, listeners, viewer, viewerStopping, cache, checkpoint,
          resolution>>
persistent == <<cache, checkpoint, resolution>>
session == <<leases, listeners, viewer, viewerStopping>>

Attempt(phase, detached, trackers, dispatched, retry) ==
    [ phase |-> phase, detached |-> detached, trackers |-> trackers,
      dispatched |-> dispatched, ack |-> "none", metadata |-> "none",
      opened |-> FALSE, stop |-> FALSE, outcome |-> "none", retry |-> retry ]

Init ==
    /\ job = [r \in Requests |-> Attempt("idle", FALSE, "file", FALSE, FALSE)]
    /\ leases = {}
    /\ listeners = {}
    /\ viewer = NoViewer
    /\ viewerStopping = FALSE
    /\ cache \in CacheStates
    /\ checkpoint \in Checkpoints
    /\ resolution = "none"

BeginAttempt(r, detached, trackers) ==
    /\ job[r].phase \in {"idle", "cancelled", "duplicate", "pending", "released"}
    /\ job' = [job EXCEPT ![r] = Attempt(
           IF detached THEN "picker" ELSE "dispatched",
           detached, trackers, ~detached, job[r].outcome = "stopped")]
    /\ UNCHANGED <<session, persistent>>

CancelPicker(r) ==
    /\ job[r].phase = "picker"
    /\ job' = [job EXCEPT ![r].phase = "cancelled"]
    /\ UNCHANGED <<session, persistent>>

ConfirmPicker(r) ==
    /\ job[r].phase = "picker"
    /\ job' = [job EXCEPT ![r].phase = "dispatched", ![r].dispatched = TRUE]
    /\ UNCHANGED <<session, persistent>>

Acquire(r) ==
    /\ job[r].phase = "dispatched"
    /\ leases = {}
    /\ leases' = leases \cup {r}
    /\ job' = [job EXCEPT ![r].phase = "locked"]
    /\ UNCHANGED <<listeners, viewer, viewerStopping, persistent>>

Resolving(r) == job[r].phase \in {"resolving", "fetching", "verified", "prepared"}
Active(r) ==
    /\ r \in listeners
    /\ IF Resolving(r) THEN r = Magnet ELSE
          job[r].phase = "ready" /\ checkpoint # "complete"

LockBusy(r) ==
    /\ job[r].phase = "dispatched"
    /\ leases # {}
    /\ job' = [job EXCEPT
           ![r].phase = IF job[r].detached THEN "contended" ELSE "pending"]
    /\ UNCHANGED <<session, persistent>>

ReadDuplicateStatus(r) ==
    /\ job[r].phase = "contended"
    /\ LET active == {owner \in Requests : Active(owner)}
       IN job' = [job EXCEPT ![r].phase =
               IF active = {} THEN "pending"
               ELSE IF Magnet \in active /\ Resolving(Magnet)
                    THEN "sawResolving" ELSE "sawActive"]
    /\ UNCHANGED <<session, persistent>>

ConnectForDuplicate(r, connected) ==
    /\ job[r].phase \in {"sawResolving", "sawActive"}
    /\ connected => listeners # {}
    /\ job' = [job EXCEPT
           ![r].phase = IF connected THEN "duplicate" ELSE "pending",
           ![r].ack = IF ~connected THEN "none"
                     ELSE IF job[r].phase = "sawResolving"
                          THEN "alreadyResolving" ELSE "alreadyActive"]
    /\ UNCHANGED <<session, persistent>>

PublishResolving(r) ==
    /\ r = Magnet
    /\ job[r].phase = "locked"
    /\ listeners' = listeners \cup {r}
    /\ resolution' = "resolving"
    /\ job' = [job EXCEPT ![r].phase = "resolving"]
    /\ UNCHANGED <<leases, viewer, viewerStopping, cache, checkpoint>>

ReadTorrent(r) ==
    /\ r = Torrent
    /\ job[r].phase = "locked"
    /\ job' = [job EXCEPT ![r].phase = "verified", ![r].metadata = "torrent"]
    /\ UNCHANGED <<session, persistent>>

Acknowledge(r) ==
    /\ job[r].detached /\ job[r].ack = "none"
    /\ job[r].phase \in {"resolving", "ready"}
    /\ r \in listeners
    /\ job' = [job EXCEPT ![r].ack =
           IF job[r].phase = "resolving" THEN "resolving"
           ELSE IF checkpoint = "complete" THEN "complete" ELSE "ready"]
    /\ UNCHANGED <<session, persistent>>

Running(r) == ~job[r].detached \/ job[r].ack # "none"
CanResolve(r, phase) ==
    /\ r = Magnet
    /\ job[r].phase = phase
    /\ Running(r)
    /\ ~job[r].stop

CacheUsable(r) ==
    /\ job[r].trackers # "unsupported"
    /\ (cache = "verified" \/ (cache = "trackerless" /\ job[r].trackers = "supported"))

CacheHit(r) ==
    /\ CanResolve(r, "resolving")
    /\ CacheUsable(r)
    /\ job' = [job EXCEPT ![r].phase = "verified", ![r].metadata = "cache"]
    /\ UNCHANGED <<session, persistent>>

BeginFetch(r) ==
    /\ CanResolve(r, "resolving")
    /\ ~CacheUsable(r)
    /\ job[r].trackers = "supported"
    /\ job' = [job EXCEPT ![r].phase = "fetching"]
    /\ UNCHANGED <<session, persistent>>

AcceptPeerMetadata(r) ==
    /\ CanResolve(r, "fetching")
    /\ job' = [job EXCEPT ![r].phase = "verified", ![r].metadata = "peer"]
    /\ UNCHANGED <<session, persistent>>

FinishResolution(r, outcome) ==
    /\ r = Magnet
    /\ job[r].phase \in {"resolving", "fetching"}
    /\ Running(r)
    /\ IF outcome = "stopped" THEN job[r].stop
       ELSE ~job[r].stop /\ (job[r].phase = "fetching" \/
            (~CacheUsable(r) /\ job[r].trackers # "supported"))
    /\ resolution' = outcome
    /\ job' = [job EXCEPT ![r].phase = "terminal", ![r].outcome = outcome]
    /\ UNCHANGED <<session, cache, checkpoint>>

OpenOutput(r) ==
    /\ job[r].phase = "verified"
    /\ job' = [job EXCEPT ![r].phase = "prepared", ![r].opened = TRUE]
    /\ cache' = IF r = Torrent /\ job[r].trackers = "trackerless" THEN "trackerless"
                 ELSE "verified"
    /\ checkpoint' = IF checkpoint = "none" THEN "empty" ELSE checkpoint
    /\ UNCHANGED <<session, resolution>>

PublishReady(r) ==
    /\ job[r].phase = "prepared"
    /\ listeners' = listeners \cup {r}
    /\ resolution' = "none"
    /\ job' = [job EXCEPT ![r].phase = "ready"]
    /\ UNCHANGED <<leases, viewer, viewerStopping, cache, checkpoint>>

RecordPiece(r) ==
    /\ job[r].phase = "ready"
    /\ Running(r) /\ ~job[r].stop
    /\ checkpoint \in {"empty", "partial"}
    /\ checkpoint' = IF checkpoint = "empty" THEN "partial" ELSE "complete"
    /\ UNCHANGED <<job, session, cache, resolution>>

FinishDownload(r) ==
    /\ job[r].phase = "ready"
    /\ Running(r)
    /\ job[r].stop \/ checkpoint = "complete"
    /\ job' = [job EXCEPT ![r].phase = "terminal",
           ![r].outcome = IF checkpoint = "complete" THEN "completed" ELSE "stopped"]
    /\ UNCHANGED <<session, persistent>>

Release(r) ==
    /\ job[r].phase = "terminal"
    /\ leases' = leases \ {r}
    /\ listeners' = listeners \ {r}
    /\ viewer' = IF viewer = r THEN NoViewer ELSE viewer
    /\ viewerStopping' = IF viewer = r THEN FALSE ELSE viewerStopping
    /\ job' = [job EXCEPT ![r].phase = "released"]
    /\ UNCHANGED persistent

Attach(r) ==
    /\ viewer = NoViewer
    /\ Active(r)
    /\ viewer' = r
    /\ UNCHANGED <<job, leases, listeners, viewerStopping, persistent>>

AttachedEsc(r) ==
    /\ viewer = r /\ ~viewerStopping
    /\ viewer' = NoViewer
    /\ UNCHANGED <<job, leases, listeners, viewerStopping, persistent>>

AttachedStop(r) ==
    /\ viewer = r /\ ~viewerStopping
    /\ job[r].phase # "terminal"
    /\ viewerStopping' = TRUE
    /\ job' = [job EXCEPT ![r].stop = TRUE]
    /\ UNCHANGED <<leases, listeners, viewer, persistent>>

ExternalStop(r) ==
    /\ Active(r) /\ ~job[r].stop
    /\ job' = [job EXCEPT ![r].stop = TRUE]
    /\ UNCHANGED <<session, persistent>>

OwnerEsc(r) ==
    /\ ~job[r].detached
    /\ r \in listeners
    /\ job[r].phase # "terminal" /\ ~job[r].stop
    /\ job' = [job EXCEPT ![r].stop = TRUE]
    /\ UNCHANGED <<session, persistent>>

Next ==
    \E r \in Requests :
      \/ \E detached \in BOOLEAN, trackers \in Trackers(r) : BeginAttempt(r, detached, trackers)
      \/ CancelPicker(r) \/ ConfirmPicker(r) \/ Acquire(r) \/ LockBusy(r)
      \/ ReadDuplicateStatus(r)
      \/ \E connected \in BOOLEAN : ConnectForDuplicate(r, connected)
      \/ PublishResolving(r) \/ ReadTorrent(r) \/ Acknowledge(r)
      \/ CacheHit(r) \/ BeginFetch(r) \/ AcceptPeerMetadata(r)
      \/ \E outcome \in {"stopped", "failed"} : FinishResolution(r, outcome)
      \/ OpenOutput(r) \/ PublishReady(r) \/ RecordPiece(r) \/ FinishDownload(r) \/ Release(r)
      \/ Attach(r) \/ AttachedEsc(r) \/ AttachedStop(r) \/ ExternalStop(r) \/ OwnerEsc(r)

Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A r \in Requests :
           /\ WF_vars(Acknowledge(r))
           /\ WF_vars(FinishResolution(r, "stopped"))
           /\ WF_vars(OpenOutput(r))
           /\ WF_vars(PublishReady(r))
           /\ WF_vars(FinishDownload(r))
           /\ WF_vars(Release(r))

Types ==
    /\ job \in [Requests -> [phase : Phases, detached : BOOLEAN,
           trackers : Trackers(Magnet) \cup Trackers(Torrent),
           dispatched : BOOLEAN, ack : Acks, metadata : Metadata,
           opened : BOOLEAN, stop : BOOLEAN, outcome : Outcomes, retry : BOOLEAN]]
    /\ leases \subseteq Requests
    /\ listeners \subseteq Requests
    /\ viewer \in Requests \cup {NoViewer}
    /\ viewerStopping \in BOOLEAN
    /\ cache \in CacheStates
    /\ checkpoint \in Checkpoints
    /\ resolution \in ResolutionStates

OneOwner == Cardinality(leases) <= 1
WorkersHoldLock ==
    /\ listeners \subseteq leases
    /\ (viewer # NoViewer => viewer \in listeners)
    /\ \A r \in Requests :
          r \in leases <=> job[r].phase \in {
               "locked", "resolving", "fetching", "verified", "prepared", "ready", "terminal"}

CancelledBeforeDispatch ==
    \A r \in Requests : job[r].phase = "cancelled" =>
         /\ ~job[r].dispatched /\ job[r].ack = "none" /\ ~job[r].opened
         /\ r \notin leases /\ r \notin listeners

OnlyVerifiedMetadataOpensOutput ==
    /\ job[Magnet].opened =>
          /\ job[Magnet].metadata \in {"cache", "peer"}
          /\ job[Magnet].ack = IF job[Magnet].detached THEN "resolving" ELSE "none"
    /\ job[Torrent].opened => job[Torrent].metadata = "torrent"

AcknowledgementIsOwned ==
    \A r \in Requests :
        /\ job[r].phase = "resolving" /\ job[r].ack # "none" =>
               r \in leases \cap listeners /\ resolution = "resolving" /\ ~job[r].opened
        /\ job[r].ack \in {"alreadyResolving", "alreadyActive"} =>
               r \notin leases /\ r \notin listeners /\ ~job[r].opened
        /\ r = Torrent /\ job[r].ack \in {"ready", "complete"} => job[r].opened

SafeSideEffects ==
    [] [\A r \in Requests :
        /\ job[r].phase # job'[r].phase /\
               job'[r].phase \in {"cancelled", "duplicate", "pending"} =>
               UNCHANGED <<session, persistent>>
        /\ job[r].ack = "none" /\ job'[r].ack = "resolving" =>
               r \in leases \cap listeners /\ resolution = "resolving" /\ ~job[r].opened
        /\ job[r].phase = "contended" /\ job'[r].phase = "sawResolving" =>
               Magnet \in leases /\ Active(Magnet) /\ Resolving(Magnet)
        /\ job[r].phase = "contended" /\ job'[r].phase = "sawActive" =>
               \E owner \in leases : Active(owner) /\ ~Resolving(owner)
        /\ job[r].ack = "none" /\ job'[r].ack = "alreadyResolving" =>
               job[r].phase = "sawResolving" /\ listeners # {}
        /\ job[r].ack = "none" /\ job'[r].ack = "alreadyActive" =>
               job[r].phase = "sawActive" /\ listeners # {}
        /\ job[r].phase = "released" /\ job'[r].phase \in {"picker", "dispatched"} =>
               UNCHANGED <<session, persistent>>
        /\ job[r].metadata = "none" /\ job'[r].metadata = "cache" =>
               CacheUsable(r)
        /\ job[r].phase \in {"resolving", "fetching"} =>
               (r \in leases' /\ UNCHANGED <<cache, checkpoint>>)
        /\ job[r].phase \in {"locked", "resolving", "fetching"} /\
               job'[r].phase \in {"resolving", "fetching", "terminal"} =>
               ~job'[r].opened
        /\ job'[r].opened /\ ~job[r].opened =>
               r \in leases /\ job[r].metadata # "none"
        /\ viewer = r /\ ~viewerStopping /\ viewer' = NoViewer /\ r \in leases' =>
               job'[r].stop = job[r].stop
        /\ job[r].stop /\ job[r].phase \in {"resolving", "fetching"} =>
               job'[r].phase \in {job[r].phase, "terminal"}
       ]_vars

StopReleasesLock ==
    \A r \in Requests : (r \in leases /\ job[r].stop) ~> (r \notin leases)

=============================================================================
