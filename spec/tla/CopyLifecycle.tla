--------------------------- MODULE CopyLifecycle ----------------------------
(***************************************************************************)
(* One key while one membership change moves it: the key's old owners      *)
(* (Sources), the node it moves to (T), one client issuing writes one at a *)
(* time, the copies the change hands T, and each old owner's forward queue *)
(* to T. SCRIPT picks the change:                                          *)
(*   "join"   T joins; the owners after it are (Sources \ Displaced)       *)
(*            \cup {T}.                                                    *)
(*   "leave"  the one node in Displaced decommissions, and T is the node   *)
(*            that enters the key's owners in its place.                   *)
(*                                                                         *)
(* What each action stands for in the code (src/server.rs, src/cache.rs):  *)
(*                                                                         *)
(*   StartOp / ApplyLeg  a client write fanned out to the owners by the    *)
(*                 client's node list; an old owner pushes what it applied *)
(*                 onto its forward queue to T (forward_result,            *)
(*                 leave_target_for), a clear included (route_clear,       *)
(*                 leave_clear_targets). A node that has given the key up  *)
(*                 answers W, and the leg goes to T (W_RETRY) or is        *)
(*                 dropped, as an SDK drops a refused replica leg.         *)
(*   push          TargetQueue::push coalesces a write with the one        *)
(*                 waiting for the same key; a clear or a relayed copy is  *)
(*                 appended and ends the coalescing.                       *)
(*   Deliver       drain_forward_queue: one entry at a time, in order.     *)
(*   at T          Cache::handoff_set (unconditional), handoff_delete      *)
(*                 (removes and tombstones), handoff_set_if_absent         *)
(*                 (refused when present or tombstoned); a clear removes   *)
(*                 and leaves no tombstone.                                *)
(*   Peek / Send   run_migration: peek_entry_for_handoff, then a put-if-   *)
(*                 absent copy on the transfer's own stream; a displaced   *)
(*                 source marks its copy dead (mark_migrated).             *)
(*   Replay        drain_pending_clears: a clear taken while the transfer  *)
(*                 runs is replayed on the transfer's stream between two   *)
(*                 keys, so after a copy already peeked.                   *)
(*   Promote       discovery publishes the joiner, which holds client      *)
(*                 writes from then on (the join fence) until every source *)
(*                 has closed its window (Close), or for 2 s (GiveUp).     *)
(*   Confirm       a source learns from a heartbeat ack that the join is   *)
(*                 confirmed: a displaced source answers W, and every      *)
(*                 source stops forwarding unless the join displaced no    *)
(*                 owner.                                                  *)
(*   Close         close_join_window: the joiner's K confirms the join,    *)
(*                 waits for the source's queue to drain, and is answered. *)
(*   NextJoin      the next join's M reaches a source, which keeps the     *)
(*                 joiner as a lingering one, treated as confirmed.        *)
(*   Arrive        a survivor's re-replication copy reaching a source that *)
(*                 holds nothing: stored put-if-absent, relayed to an      *)
(*                 unconfirmed joiner, and marked by a displaced source    *)
(*                 (mark_if_join_took).                                    *)
(*   Sweep         run_sweep removing marked dead copies.                  *)
(*   Abandon / Dropped  run_migration's rollback: take_join_marks and the  *)
(*                 unmark (marks restored, forwards revoked), then the     *)
(*                 guard dropping the slot.                                *)
(*   DrainPeek / DrainSend  run_decommission: the leaver reads its copy    *)
(*                 and, after checking its discovery contact               *)
(*                 (await_drain_contact), sends it as a plain write to T.  *)
(*   DrainStop     the drain stopping once the leaver may have been        *)
(*                 evicted.                                                *)
(*   Leave / GiveUp  fence_and_leave: the leaver holds client writes until *)
(*                 its queue to T is drained (or for 2 s), sends the       *)
(*                 leave, and answers W from then on.                      *)
(*   Evict         discovery evicts the leaver mid-drain; clients take the *)
(*                 list without it, and the leaver is not told.            *)
(*   PassSend      a survivor's re-replication after the leave or the      *)
(*                 eviction: a put-if-absent copy to T, after which the    *)
(*                 survivor mirrors its writes to T.                       *)
(*                                                                         *)
(* Left out: TTLs other than an expiring touch, tombstone expiry, the      *)
(* ownership reclaim pass, the mirror window closing, lingering joiners'   *)
(* own transfers, a second leave, discovery replicas, multi-key batches,   *)
(* connection failures, concurrent clients, and how a                      *)
(* re-replication copy races client writes (Membership.tla's; Arrive comes *)
(* with no op in flight). Time is left out too: a 2 s hold that runs out   *)
(* is a step that can come at any moment (GiveUp, history flag unfenced).  *)
(* A source that learns of the confirmation while a leg of an op started   *)
(* before the promotion is still on its way to it sets the history flag    *)
(* untimed, and the invariants leave such behaviours out: the leg lands    *)
(* within milliseconds, and the rest of the transfer, the completion       *)
(* reports and the promotion come between the two.                         *)
(*                                                                         *)
(* The flags switch individual fixes off to check that the model finds     *)
(* the bug each one fixed:                                                 *)
(*   INFLIGHT      not a fix: messages on their way. A forward taken off  *)
(*                 its queue (Take) is on its way while later writes      *)
(*                 queue behind it, and those are not merged into it; a K *)
(*                 that reached a source (Ask) is answered even once T's  *)
(*                 fence has given up. Off, taking and delivering are one *)
(*                 step, and a source closes only while the fence holds.  *)
(*   TOMB_DELETE   a forwarded delete tombstones the key on T.             *)
(*   TOMB_EXPIRY   a forwarded expiry (touch with TTL 0) does the same.    *)
(*   HOLD_MARKS    dead copies are swept only once the join is confirmed.  *)
(*   CLEAR_FORWARD a clear taken during the transfer is also queued        *)
(*                 behind the writes forwarded before it.                  *)
(*   K_LINGERING   K from a joiner that became a lingering one waits for   *)
(*                 its queue too.                                          *)
(*   DRAIN_STOPS   the drain sends nothing once discovery evicted the      *)
(*                 leaver.                                                 *)
(*   MARK_ATOMIC   a copy arriving during a rollback is not marked.        *)
(* POST_CONFIRM_WRITES lets the client write after the change is           *)
(* published, by the old list or the new one. W_RETRY: see ApplyLeg.       *)
(* SECOND_JOIN lets the next join reach the sources (NextJoin). EVICT lets *)
(* discovery evict the leaver mid-drain. Empty: sources that start without *)
(* the key and receive it by Arrive.                                       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS SCRIPT, Sources, Displaced, T, MaxOps, Kinds,
          TOMB_DELETE, TOMB_EXPIRY, HOLD_MARKS, CLEAR_FORWARD,
          K_LINGERING, DRAIN_STOPS, MARK_ATOMIC,
          POST_CONFIRM_WRITES, W_RETRY, SECOND_JOIN, EVICT, Empty,
          INFLIGHT

ASSUME /\ SCRIPT \in {"join", "leave"}
       /\ Displaced \subseteq Sources /\ T \notin Sources
       /\ Empty \subseteq Sources /\ (SCRIPT = "leave" => Empty = {})
       /\ SCRIPT = "leave" => Cardinality(Displaced) = 1
       /\ Kinds \subseteq {"set", "del", "expire", "clear"}
       /\ MaxOps \in Nat

Nodes   == Sources \cup {T}
Absent  == 0          \* no live entry (removed, expired, never written)
Initial == 1          \* the value the key held before the change
\* Op n writes the value n + 1, so every written value is distinct and a
\* later op's value is larger.
Vals    == 1..(MaxOps + 1)

OldOwners == Sources
NewOwners == (Sources \ Displaced) \cup {T}
Leaver    == CHOOSE l \in Displaced : TRUE
Senders   == IF SCRIPT = "join" THEN Sources ELSE Displaced
Survivors == Sources \ Displaced

VARIABLES
    store,     \* [Nodes -> Vals \cup {Absent}]
    tsrc,      \* which path wrote store[T]: "none", "xfer", "fwd",
               \* "client", "pass"
    tomb,      \* T holds a handoff tombstone for the key
    xst,       \* [Sources -> {"idle", "peeked", "done"}]: transfer or drain
    xval,      \* [Sources -> Vals \cup {Absent}]: the value it peeked
    pclear,    \* [Sources -> {0} \cup Vals]: the op of a clear waiting for
               \* Replay
    marked,    \* [Sources -> BOOLEAN]: dead-copy mark
    fwd,       \* [Sources -> Seq(msg)]: the forward queue to T; with
               \* INFLIGHT its head may be taken (on its way)
    phase,     \* "transfer", "completed", "published", "aborting", "abandoned"
    fence,     \* "none", "hold", "open": T's join fence, or the leaver's
    confirmed, \* [Sources -> BOOLEAN]: the source treats the join as confirmed
    closed,    \* [Sources -> BOOLEAN]: the source answered T's K
    lingering, \* [Sources -> BOOLEAN]: the next join reached the source
    evicted,   \* discovery evicted the leaver
    passed,    \* [Sources -> BOOLEAN]: the survivor's pass has run
    ops,       \* client ops started so far
    legs,      \* nodes the current op has yet to reach
    cur,       \* the current op: [kind |-> ..., val |-> ...]
    final,     \* what the last op left: its value, or Absent
    raced,     \* history: a client write reached T while an older forward
               \* was still queued for it
    unfenced,  \* history: a fence's 2 s hold ran out (GiveUp)
    dropped,   \* history: a clear landed on T after a later op's write
    early,     \* the current op started before the change was published
    untimed,   \* history: a source learnt of the confirmation before a leg
               \* of an op started before the promotion reached it
    tver,      \* the op whose write T holds (0 before T holds anything)
    overtaken, \* history: a forward replaced a newer forward on T
    stalecopy, \* history: the drain's copy replaced a newer write on T
    arrived,   \* [Sources -> BOOLEAN]: a source in Empty got its copy (Arrive)
    asked      \* [Sources -> BOOLEAN]: with INFLIGHT, a K from T's fence has
               \* reached the source and is being handled (Ask)

vars == <<store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase, fence,
          confirmed, closed, lingering, evicted, passed, ops, legs, cur,
          final, raced, unfenced, dropped, early, untimed, tver, overtaken,
          stalecopy, arrived, asked>>

Msg(kind, val) == [kind |-> kind, val |-> val, taken |-> FALSE]
Writes == {"set", "del", "expire"}

TypeOK ==
    /\ store \in [Nodes -> Vals \cup {Absent}]
    /\ tsrc \in {"none", "xfer", "fwd", "client", "pass"}
    /\ tomb \in BOOLEAN
    /\ xst \in [Sources -> {"idle", "peeked", "done"}]
    /\ xval \in [Sources -> Vals \cup {Absent}]
    /\ pclear \in [Sources -> {0} \cup Vals]
    /\ marked \in [Sources -> BOOLEAN]
    /\ \A s \in Sources : Len(fwd[s]) <= MaxOps
    /\ phase \in {"transfer", "completed", "published", "aborting",
                  "abandoned"}
    /\ fence \in {"none", "hold", "open"}
    /\ confirmed \in [Sources -> BOOLEAN]
    /\ closed \in [Sources -> BOOLEAN]
    /\ lingering \in [Sources -> BOOLEAN]
    /\ evicted \in BOOLEAN
    /\ passed \in [Sources -> BOOLEAN]
    /\ legs \subseteq Nodes
    /\ ops \in 0..MaxOps
    /\ cur \in [kind : Kinds \cup {"set"}, val : Vals, taken : {FALSE}]
    /\ final \in Vals \cup {Absent}
    /\ raced \in BOOLEAN
    /\ unfenced \in BOOLEAN
    /\ dropped \in BOOLEAN
    /\ early \in BOOLEAN
    /\ untimed \in BOOLEAN
    /\ tver \in 0..(MaxOps + 1)
    /\ overtaken \in BOOLEAN
    /\ stalecopy \in BOOLEAN
    /\ arrived \in [Sources -> BOOLEAN]
    /\ asked \in [Sources -> BOOLEAN]

Init ==
    /\ store = [n \in Nodes |->
                 IF n = T \/ n \in Empty THEN Absent ELSE Initial]
    /\ tsrc = "none"
    /\ tomb = FALSE
    /\ xst = [s \in Sources |-> IF s \in Senders THEN "idle" ELSE "done"]
    /\ xval = [s \in Sources |-> Absent]
    /\ pclear = [s \in Sources |-> 0]
    /\ marked = [s \in Sources |-> FALSE]
    /\ fwd = [s \in Sources |-> <<>>]
    /\ phase = "transfer"
    /\ fence = "none"
    /\ confirmed = [s \in Sources |-> FALSE]
    /\ closed = [s \in Sources |-> FALSE]
    /\ lingering = [s \in Sources |-> FALSE]
    /\ evicted = FALSE
    /\ passed = [s \in Sources |-> FALSE]
    /\ ops = 0
    /\ legs = {}
    /\ cur = Msg("set", Initial)
    /\ final = Initial
    /\ raced = FALSE
    /\ unfenced = FALSE
    /\ dropped = FALSE
    /\ early = TRUE
    /\ untimed = FALSE
    /\ tver = 0
    /\ overtaken = FALSE
    /\ stalecopy = FALSE
    /\ arrived = [s \in Sources |-> FALSE]
    /\ asked = [s \in Sources |-> FALSE]

Result(op) == IF op.kind = "set" THEN op.val ELSE Absent

Push(q, m) ==
    IF q /= <<>> /\ q[Len(q)].kind \in Writes /\ m.kind \in Writes
       /\ ~q[Len(q)].taken
      THEN [q EXCEPT ![Len(q)] = m]
      ELSE Append(q, m)

(* Clients take the new list once the change is published (or the leaver *)
(* evicted); until then every client routes by the old one.               *)
NewListOut == phase = "published" \/ evicted

StartOp(kind, route) ==
    /\ legs = {}
    /\ ops < MaxOps
    /\ \/ route = "old" /\ (~NewListOut \/ POST_CONFIRM_WRITES)
       \/ route = "new" /\ NewListOut /\ POST_CONFIRM_WRITES
    /\ LET op == Msg(kind, ops + 2) IN
         /\ cur' = op
         /\ final' = Result(op)
    /\ legs' = IF route = "old" THEN OldOwners ELSE NewOwners
    /\ ops' = ops + 1
    /\ early' = ~NewListOut
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase,
                   fence, confirmed, closed, lingering, evicted, passed,
                   raced, unfenced, dropped, untimed, tver, overtaken,
                   stalecopy, arrived>>

(* Whether source s pushes what it applies onto its queue to T: in a     *)
(* leave, the leaver, and a survivor once its pass has run (its mirror). *)
Forwards(s) ==
    IF SCRIPT = "join"
      THEN /\ phase \in {"transfer", "completed", "published"}
           /\ (~confirmed[s] \/ Displaced = {})
      ELSE s = Leaver \/ passed[s]

(* Whether a source refuses a client write with W: a displaced source     *)
(* that treats the join as confirmed, or a leaver that has left.          *)
Refuses(s) ==
    IF SCRIPT = "join"
      THEN s \in Displaced /\ confirmed[s]
      ELSE s = Leaver /\ phase = "published"

(* A client write held: on T by the join fence, on the leaver by its      *)
(* leave fence.                                                           *)
Held(n) ==
    \/ SCRIPT = "join" /\ n = T /\ fence = "hold"
    \/ SCRIPT = "leave" /\ n = Leaver /\ fence = "hold"

(* A clear taken while the join's transfer runs waits for Replay.        *)
PendingClear ==
    SCRIPT = "join" /\ cur.kind = "clear" /\ phase = "transfer"

ApplyLeg(n) ==
    /\ n \in legs
    /\ ~Held(n)
    /\ legs' = IF n /= T /\ Refuses(n) /\ W_RETRY
                 THEN (legs \ {n}) \cup {T}
                 ELSE legs \ {n}
    /\ IF n = T
         THEN /\ store' = [store EXCEPT ![T] = Result(cur)]
              /\ tsrc' = "client"
              /\ tver' = cur.val
              /\ raced' = \/ raced
                          \/ \E s \in Sources :
                               \E i \in 1..Len(fwd[s]) :
                                   [fwd[s][i] EXCEPT !.taken = FALSE] /= cur
              /\ UNCHANGED <<asked, fwd, marked, pclear>>
         ELSE /\ UNCHANGED <<asked, raced, tsrc, tver>>
              /\ IF Refuses(n)
                   THEN UNCHANGED <<asked, store, fwd, marked, pclear>>
                   ELSE /\ store' = [store EXCEPT ![n] = Result(cur)]
                        /\ marked' = [marked EXCEPT ![n] = FALSE]
                        /\ pclear' = IF PendingClear
                                       THEN [pclear EXCEPT ![n] = cur.val]
                                       ELSE pclear
                        /\ fwd' = IF Forwards(n)
                                       /\ (~PendingClear \/ CLEAR_FORWARD)
                                    THEN [fwd EXCEPT ![n] = Push(fwd[n], cur)]
                                    ELSE fwd
    /\ UNCHANGED <<asked, tomb, xst, xval, phase, fence, confirmed, closed,
                   lingering, evicted, passed, ops, cur, final, unfenced,
                   dropped, overtaken, stalecopy, arrived, early, untimed>>

(* A clear landing on T after a later op's write removed that write: the *)
(* accepted clear-copy item of docs/architecture.html.                    *)
DropsLater(clear) == store[T] /= Absent /\ tver > clear

(* With INFLIGHT: the head of the queue is on its way to T.              *)
Take(s) ==
    /\ INFLIGHT
    /\ fwd[s] /= <<>>
    /\ ~Head(fwd[s]).taken
    /\ phase \notin {"aborting", "abandoned"}
    /\ fwd' = [fwd EXCEPT ![s][1].taken = TRUE]
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, phase, fence,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

Deliver(s) ==
    /\ fwd[s] /= <<>>
    /\ INFLIGHT => Head(fwd[s]).taken
    /\ phase \notin {"aborting", "abandoned"}
    /\ LET m == Head(fwd[s])
           refused == m.kind = "copy" /\ (tomb \/ store[T] /= Absent)
       IN
         /\ store' = IF refused THEN store
                    ELSE [store EXCEPT ![T] =
                            IF m.kind = "copy" THEN m.val ELSE Result(m)]
         /\ tomb' = \/ tomb
                    \/ m.kind = "del" /\ TOMB_DELETE
                    \/ m.kind = "expire" /\ TOMB_EXPIRY
         /\ dropped' = (dropped \/ (m.kind = "clear" /\ DropsLater(m.val)))
         /\ overtaken' = \/ overtaken
                         \/ ~refused /\ tsrc = "fwd" /\ tver > m.val
         /\ tver' = IF refused THEN tver ELSE m.val
         /\ tsrc' = IF refused THEN tsrc ELSE "fwd"
    /\ fwd' = [fwd EXCEPT ![s] = Tail(fwd[s])]
    /\ UNCHANGED <<asked, xst, xval, pclear, marked, phase, fence, confirmed, closed,
                   lingering, evicted, passed, ops, legs, cur, final, raced,
                   unfenced, stalecopy, arrived, early, untimed>>

-----------------------------------------------------------------------------
(* The join.                                                               *)

Peek(s) ==
    /\ SCRIPT = "join"
    /\ phase = "transfer"
    /\ xst[s] = "idle"
    /\ IF store[s] = Absent
         THEN /\ xst' = [xst EXCEPT ![s] = "done"]
              /\ UNCHANGED xval
         ELSE /\ xst' = [xst EXCEPT ![s] = "peeked"]
              /\ xval' = [xval EXCEPT ![s] = store[s]]
    /\ UNCHANGED <<asked, store, tsrc, tomb, pclear, marked, fwd, phase, fence,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

Send(s) ==
    /\ SCRIPT = "join"
    /\ phase = "transfer"
    /\ xst[s] = "peeked"
    /\ IF tomb \/ store[T] /= Absent
         THEN UNCHANGED <<asked, store, tsrc, tver>>
         ELSE /\ store' = [store EXCEPT ![T] = xval[s]]
              /\ tsrc' = "xfer"
              /\ tver' = xval[s]
    /\ xst' = [xst EXCEPT ![s] = "done"]
    /\ marked' = [marked EXCEPT ![s] = (s \in Displaced)]
    /\ UNCHANGED <<asked, tomb, xval, pclear, fwd, phase, fence, confirmed, closed,
                   lingering, evicted, passed, ops, legs, cur, final, raced,
                   unfenced, dropped, overtaken, stalecopy, arrived, early,
                   untimed>>

Replay(s) ==
    /\ SCRIPT = "join"
    /\ phase = "transfer"
    /\ pclear[s] /= 0
    /\ xst[s] /= "peeked"
    /\ store' = [store EXCEPT ![T] = Absent]
    /\ dropped' = (dropped \/ DropsLater(pclear[s]))
    /\ pclear' = [pclear EXCEPT ![s] = 0]
    /\ tver' = pclear[s]
    /\ UNCHANGED <<asked, tsrc, tomb, xst, xval, marked, fwd, phase, fence,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, overtaken, stalecopy, arrived,
                   early, untimed>>

Complete ==
    /\ phase = "transfer"
    /\ \A s \in Sources : xst[s] = "done" /\ pclear[s] = 0
    /\ phase' = "completed"
    /\ fence' = IF SCRIPT = "leave" THEN "hold" ELSE fence
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

Promote ==
    /\ SCRIPT = "join"
    /\ phase = "completed"
    /\ phase' = "published"
    /\ fence' = "hold"
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

Confirm(s) ==
    /\ SCRIPT = "join"
    /\ phase = "published"
    /\ untimed' = (untimed \/ (s \in legs /\ early))
    /\ ~confirmed[s]
    /\ confirmed' = [confirmed EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase,
                   fence, closed, lingering, evicted, passed, ops, legs, cur,
                   final, raced, unfenced, dropped, early, tver, overtaken,
                   stalecopy, arrived>>

(* With INFLIGHT: T's fence asks the source to close (K), and the source  *)
(* starts handling it. A fence that gives up stops asking, but a K that   *)
(* has reached a source is answered all the same.                         *)
Ask(s) ==
    /\ INFLIGHT
    /\ SCRIPT = "join"
    /\ phase = "published"
    /\ fence = "hold"
    /\ ~closed[s] /\ ~asked[s]
    /\ asked' = [asked EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase,
                   fence, confirmed, closed, lingering, evicted, passed, ops,
                   legs, cur, final, raced, unfenced, dropped, early, untimed,
                   tver, overtaken, stalecopy, arrived>>

Close(s) ==
    /\ SCRIPT = "join"
    /\ untimed' = (untimed \/ (s \in legs /\ early))
    /\ phase = "published"
    /\ fence = "hold" \/ (fence = "open" /\ unfenced /\ asked[s])
    /\ ~closed[s]
    /\ fwd[s] = <<>> \/ (lingering[s] /\ ~K_LINGERING)
    /\ closed' = [closed EXCEPT ![s] = TRUE]
    /\ confirmed' = [confirmed EXCEPT ![s] = TRUE]
    /\ fence' = IF \A o \in Sources \ {s} : closed[o] THEN "open" ELSE fence
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase,
                   lingering, evicted, passed, ops, legs, cur, final, raced,
                   unfenced, dropped, early, tver, overtaken, stalecopy,
                   arrived>>

NextJoin(s) ==
    /\ SCRIPT = "join" /\ SECOND_JOIN
    /\ untimed' = (untimed \/ (s \in legs /\ early))
    /\ phase = "published"
    /\ ~lingering[s]
    /\ lingering' = [lingering EXCEPT ![s] = TRUE]
    /\ confirmed' = [confirmed EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase,
                   fence, closed, evicted, passed, ops, legs, cur, final,
                   raced, unfenced, dropped, early, tver, overtaken,
                   stalecopy, arrived>>

(* run_migration's rollback: take_join_marks and the unmark (marks       *)
(* restored, forwards revoked), then the guard drops the slot.            *)
Abandon ==
    /\ SCRIPT = "join"
    /\ phase \in {"transfer", "completed"}
    /\ phase' = "aborting"
    /\ marked' = [s \in Sources |-> FALSE]
    /\ fwd' = [s \in Sources |-> <<>>]
    /\ xst' = [s \in Sources |-> "done"]
    /\ pclear' = [s \in Sources |-> 0]
    /\ UNCHANGED <<asked, store, tsrc, tomb, xval, fence, confirmed, closed,
                   lingering, evicted, passed, ops, legs, cur, final, raced,
                   unfenced, dropped, early, untimed, tver, overtaken,
                   stalecopy, arrived>>

Dropped ==
    /\ phase = "aborting"
    /\ phase' = "abandoned"
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd, fence,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

(* A re-replication copy reaching a source that holds nothing (a survivor *)
(* of an eviction promoted it under a ring the join supersedes): stored   *)
(* put-if-absent, relayed to an unconfirmed joiner, and marked by a       *)
(* displaced source (mark_if_join_took). The copy comes with no op in     *)
(* flight; how a pass races client writes is Membership.tla's.            *)
Arrive(s) ==
    /\ SCRIPT = "join"
    /\ s \in Empty /\ ~arrived[s]
    /\ legs = {}
    /\ store[s] = Absent /\ final /= Absent
    /\ LET live == /\ phase \in {"transfer", "completed", "published"}
                   /\ ~confirmed[s]
           rollingBack == phase = "aborting" /\ ~MARK_ATOMIC
           marks == s \in Displaced /\ (live \/ rollingBack)
       IN /\ marked' = IF marks THEN [marked EXCEPT ![s] = TRUE] ELSE marked
          /\ fwd' = IF live
                      THEN [fwd EXCEPT ![s] = Push(fwd[s], Msg("copy", final))]
                      ELSE fwd
    /\ store' = [store EXCEPT ![s] = final]
    /\ arrived' = [arrived EXCEPT ![s] = TRUE]
    /\ UNCHANGED <<asked, tsrc, tomb, xst, xval, pclear, phase, fence, confirmed,
                   closed, lingering, evicted, passed, ops, legs, cur, final,
                   raced, unfenced, dropped, early, untimed, tver, overtaken,
                   stalecopy>>

(* A mark left once the slot is gone has no handoff to confirm or roll it *)
(* back, and the next sweep removes the copy.                              *)
SweepAllowed(s) == \/ phase = "abandoned"
                   \/ IF HOLD_MARKS THEN confirmed[s]
                                    ELSE phase \in {"completed", "published"}

Sweep(s) ==
    /\ marked[s]
    /\ SweepAllowed(s)
    /\ store' = [store EXCEPT ![s] = Absent]
    /\ marked' = [marked EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<asked, tsrc, tomb, xst, xval, pclear, fwd, phase, fence,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

-----------------------------------------------------------------------------
(* The leave.                                                              *)

DrainPeek ==
    /\ SCRIPT = "leave"
    /\ phase = "transfer"
    /\ xst[Leaver] = "idle"
    /\ IF store[Leaver] = Absent
         THEN /\ xst' = [xst EXCEPT ![Leaver] = "done"]
              /\ UNCHANGED xval
         ELSE /\ xst' = [xst EXCEPT ![Leaver] = "peeked"]
              /\ xval' = [xval EXCEPT ![Leaver] = store[Leaver]]
    /\ UNCHANGED <<asked, store, tsrc, tomb, pclear, marked, fwd, phase, fence,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

DrainSend ==
    /\ SCRIPT = "leave"
    /\ phase = "transfer"
    /\ xst[Leaver] = "peeked"
    /\ ~(DRAIN_STOPS /\ evicted)
    /\ store' = [store EXCEPT ![T] = xval[Leaver]]
    /\ tsrc' = "xfer"
    /\ tver' = xval[Leaver]
    /\ stalecopy' = (stalecopy \/ (tsrc = "fwd" /\ tver > xval[Leaver]))
    /\ xst' = [xst EXCEPT ![Leaver] = "done"]
    /\ UNCHANGED <<asked, tomb, xval, pclear, marked, fwd, phase, fence, confirmed,
                   closed, lingering, evicted, passed, ops, legs, cur, final,
                   raced, unfenced, dropped, overtaken, arrived, early,
                   untimed>>

(* The drain stops once the leaver may have been evicted.                 *)
DrainStop ==
    /\ SCRIPT = "leave" /\ DRAIN_STOPS
    /\ phase = "transfer"
    /\ evicted
    /\ xst[Leaver] /= "done"
    /\ xst' = [xst EXCEPT ![Leaver] = "done"]
    /\ UNCHANGED <<asked, store, tsrc, tomb, xval, pclear, marked, fwd, phase, fence,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

GiveUp ==
    /\ fence = "hold"
    /\ fence' = "open"
    /\ unfenced' = TRUE
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

Leave ==
    /\ SCRIPT = "leave"
    /\ phase = "completed"
    /\ \/ fence = "hold" /\ fwd[Leaver] = <<>>
       \/ fence = "open"
    /\ phase' = "published"
    /\ fence' = "open"
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd,
                   confirmed, closed, lingering, evicted, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

Evict ==
    /\ SCRIPT = "leave" /\ EVICT
    /\ phase \in {"transfer", "completed"}
    /\ ~evicted
    /\ evicted' = TRUE
    /\ UNCHANGED <<asked, store, tsrc, tomb, xst, xval, pclear, marked, fwd, phase,
                   fence, confirmed, closed, lingering, passed, ops, legs,
                   cur, final, raced, unfenced, dropped, early, untimed, tver,
                   overtaken, stalecopy, arrived>>

PassSend(s) ==
    /\ SCRIPT = "leave"
    /\ s \in Survivors
    /\ NewListOut
    /\ ~passed[s]
    /\ passed' = [passed EXCEPT ![s] = TRUE]
    /\ IF tomb \/ store[T] /= Absent \/ store[s] = Absent
         THEN UNCHANGED <<asked, store, tsrc, tver>>
         ELSE /\ store' = [store EXCEPT ![T] = store[s]]
              /\ tsrc' = "pass"
              /\ tver' = store[s]
    /\ UNCHANGED <<asked, tomb, xst, xval, pclear, marked, fwd, phase, fence,
                   confirmed, closed, lingering, evicted, ops, legs, cur,
                   final, raced, unfenced, dropped, overtaken, stalecopy,
                   arrived, early, untimed>>

-----------------------------------------------------------------------------

Next ==
    \/ \E k \in Kinds, r \in {"old", "new"} : StartOp(k, r)
    \/ \E n \in Nodes : ApplyLeg(n)
    \/ \E s \in Sources : Take(s) \/ Deliver(s) \/ Peek(s) \/ Send(s)
                          \/ Replay(s) \/ Confirm(s) \/ Ask(s) \/ Close(s)
                          \/ NextJoin(s)
                          \/ Sweep(s) \/ PassSend(s) \/ Arrive(s)
    \/ Complete \/ Promote \/ Abandon \/ Dropped \/ GiveUp
    \/ DrainPeek \/ DrainSend \/ DrainStop \/ Leave \/ Evict

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Nothing is in flight: the op reached every leg, the transfer and the  *)
(* queues are empty, the change is decided, the fence is down, the sweep *)
(* and the passes have run.                                               *)
Quiescent ==
    /\ legs = {}
    /\ \A s \in Sources : xst[s] = "done" /\ fwd[s] = <<>> /\ pclear[s] = 0
    /\ \/ phase = "abandoned"
       \/ /\ phase = "published"
          /\ fence = "open"
          /\ SCRIPT = "join" => \A s \in Sources : confirmed[s] /\ ~marked[s]
       \/ SCRIPT = "leave" /\ evicted
    /\ SCRIPT = "leave" => \A s \in Survivors : passed[s]

Settled == Quiescent /\ phase /= "abandoned" /\ ~untimed

(* Races the docs accept: a fence that ran out, a join that displaced no *)
(* owner (its window stays open), a leaver evicted while it forwards.     *)
AcceptedRace == unfenced \/ Displaced = {} \/ evicted

(* After the change T serves what the last write left, unless an accepted *)
(* race let an older forward land after a newer write, or a clear copy    *)
(* removed a later write.                                                 *)
TargetHoldsFinal ==
    Settled /\ ~(raced /\ AcceptedRace) /\ ~dropped /\ ~overtaken /\ ~stalecopy
        => store[T] = final

(* Not listed as accepted in docs/architecture.html: a source's forward  *)
(* lagging behind another source's newer forward, after the source that  *)
(* sent it closed its window and so forwards nothing newer.              *)
WithOvertakenForwards ==
    Settled /\ ~(raced /\ AcceptedRace) /\ ~dropped /\ ~stalecopy
        => store[T] = final

(* Not listed as accepted either: the leaver's drain copy, a plain write *)
(* read before a client write the leaver forwarded, landing after it.    *)
WithStaleDrainCopies ==
    Settled /\ ~(raced /\ AcceptedRace) /\ ~dropped /\ ~overtaken
        => store[T] = final

(* The same without the exceptions; expected to be violated.              *)
TargetHoldsFinalStrict ==
    Settled => store[T] = final

(* Narrower: whatever T kept from the transfer's or drain's copy is not   *)
(* older than the last write.                                             *)
TransferCopyNotStale ==
    Settled /\ tsrc = "xfer" /\ ~dropped /\ ~stalecopy => store[T] = final

(* The new owners other than T keep what the last write left.            *)
Holds(s) == s \notin Empty \/ arrived[s]

SurvivorsHoldFinal ==
    Settled /\ ~dropped => \A s \in Survivors : Holds(s) => store[s] = final

(* An abandoned join leaves every old owner with what the last write     *)
(* left: no copy is lost to the half-finished handoff.                   *)
AbandonKeepsCopies ==
    Quiescent /\ phase = "abandoned" =>
        \A s \in Sources : Holds(s) => store[s] = final

=============================================================================
