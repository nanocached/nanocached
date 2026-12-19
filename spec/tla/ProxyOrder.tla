----------------------------- MODULE ProxyOrder -----------------------------
(***************************************************************************)
(* One client connection to the proxy, pipelining requests on one key,     *)
(* and the key's owners: the primary P and the replica R, and the node A   *)
(* that takes the place of the one DISPLACE lets discovery move the key    *)
(* off. Each node applies the frames the proxy enqueues on its backend     *)
(* connection in order, and answers W to anything once the key has moved   *)
(* off it.                                                                 *)
(*                                                                         *)
(* What each action stands for in the code (src/bin/nanocached-proxy.rs):  *)
(*                                                                         *)
(*   Read       the connection's reader parses the next request and        *)
(*              ConnectionOrder::admit decides it: what it waits for (the  *)
(*              key's latest registration), whether it registers, and      *)
(*              whether it is sent inline or deferred (dispatch_ordered).  *)
(*   Dispatch   a deferred request, its waits released, is enqueued.       *)
(*   Apply      a node applies the head of its queue and answers it. A     *)
(*              primary's W re-runs the request over the refreshed ring    *)
(*              (refan_write, refan_primary_evaluated): a retry, outside   *)
(*              the order.                                                 *)
(*   Rerun      the same retry for an i/k/x, a delete or an expiring       *)
(*              touch, once the earlier results an i/k/x sent inline waits *)
(*              for are enqueued (finish_primary_evaluated awaits them     *)
(*              first).                                                    *)
(*   Result     an i/k/x, a delete or an expiring touch whose primary has  *)
(*              answered enqueues its replica leg and releases its signal. *)
(*              An i/k/x writes its result to the replicas of the ring it  *)
(*              was dispatched by (finish_primary_evaluated); a delete or  *)
(*              an expiring touch to the owners of the ring in force now   *)
(*              other than the one that answered (other_owners). An i/k/x  *)
(*              sent inline behind earlier ones first waits for theirs     *)
(*              (OrderSlot::after).                                        *)
(*   FollowUp   a replica leg answered W: a forced refresh and the frame   *)
(*              to the owner the new ring adds (send_to_added_owners).     *)
(*              For a request whose replica legs are in the order it goes  *)
(*              through the request's FollowUpGate: left out if a later    *)
(*              request has written the key since, and otherwise enqueued  *)
(*              before a later request goes (one step here: the gate, the  *)
(*              refresh and the enqueue). Any other request's follow-up    *)
(*              is a retry, outside the order.                             *)
(*   Displace / Refresh  discovery moves the key off P or R to A; the      *)
(*              proxy's ring follows on a refresh.                         *)
(*   Reply      the connection's writer answers the oldest request whose   *)
(*              legs are in.                                               *)
(*   Drain / Close / Cut  SIGTERM: the reader stops taking requests, the   *)
(*              writer delivers what is in flight, and the connection is   *)
(*              closed, or cut once the drain window runs out.             *)
(*                                                                         *)
(* Left out: other keys and connections (two connections are not ordered   *)
(* against each other), clears, multi-key requests (a batch of more than   *)
(* 64 keys registers for its namespace, which for the one key here is the  *)
(* same as a registration of the key), CAS (an i/k/x like INCR), an i/k/x  *)
(* that ends without a command (no ring or no owner), backend connection   *)
(* failures and legs re-sent after one, values (a write is identified by   *)
(* its request), and backpressure.                                         *)
(*                                                                         *)
(* The flags switch individual fixes off to check that the model finds     *)
(* the bug each one fixed:                                                 *)
(*   RESULT_ORDER  an i/k/x registers, and a later request on the key      *)
(*                 waits until its result is enqueued on the replicas.     *)
(*   AFTER_WAITS   an i/k/x sent inline behind earlier ones enqueues its   *)
(*                 result only after theirs.                               *)
(*   EXPIRE_ORDER  an expiring touch registers like an i/k/x.              *)
(*   SIGNAL_AT_ENQUEUE  a touch that does not expire, deferred, releases   *)
(*                 the key once its frames are enqueued, not once every    *)
(*                 owner has answered.                                     *)
(*   FOLLOW_UP_GATE  a replica-W follow-up of a request whose replica      *)
(*                 legs are in the order keeps to that order.              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS MaxReqs, Kinds, DISPLACE, DRAIN,
          RESULT_ORDER, AFTER_WAITS, EXPIRE_ORDER, SIGNAL_AT_ENQUEUE,
          FOLLOW_UP_GATE

ASSUME /\ MaxReqs \in Nat
       /\ Kinds \subseteq {"set", "get", "incr", "del", "touch", "expire"}
       /\ DISPLACE \subseteq {"P", "R"}

Nodes == {"P", "R", "A"}
Reqs  == 1..MaxReqs
None  == 0

\* The kinds whose replica leg goes out only after the primary answered.
AfterPrimary == {"incr", "del", "expire"}
Writes       == {"set", "incr", "del", "expire"}

VARIABLES
    kind,      \* [Reqs -> Kinds \cup {"none"}]: what each request read is
    next,      \* the next request the reader takes
    latest,    \* the key's latest registration (None: none)
    inline,    \* [Reqs -> BOOLEAN]: registered as an i/k/x sent inline
    released,  \* [Reqs -> BOOLEAN]: the request's signal is released
    st,        \* [Reqs -> {"none", "deferred", "sent", "primary", "rerun",
               \*           "done"}]
    waits,     \* [Reqs -> SUBSET Reqs]: signals a deferred request waits for
    after,     \* [Reqs -> SUBSET Reqs]: an inline i/k/x's earlier ones
    dview,     \* [Reqs -> {"old", "new"}]: the ring it was dispatched by
    legs,      \* [Reqs -> SUBSET Nodes]: legs still to answer
    queue,     \* [Nodes -> Seq(frame)]
    ver,       \* [Nodes -> 0..MaxReqs]: the request whose write a node holds
    vretry,    \* [Nodes -> BOOLEAN]: that write came by a retry
    gate,      \* [Reqs -> {"none", "open", "done"}]: the FollowUpGate
    sup,       \* [Reqs -> BOOLEAN]: a later request wrote the key since
    refused,   \* [Reqs -> BOOLEAN]: a replica leg answered W, no follow-up yet
    replied,   \* [Reqs -> BOOLEAN]
    displaced, \* "none", or the node discovery moved the key off to A
    view,      \* the proxy's ring: "old" or "new"
    draining,
    closed,    \* "open", "closed", "cut"
    overtaken, \* history: a node applied a write older than the one it held
    late       \* history: one of the two was a retry, outside the order

vars == <<kind, next, latest, inline, released, st, waits, after, dview,
          legs, queue, ver, vretry, gate, sup, refused, replied, displaced,
          view, draining, closed, overtaken, late>>

(* The key's owners by a ring, primary first. *)
Owners(v) ==
    IF v = "old" \/ displaced = "none" THEN <<"P", "R">>
    ELSE IF displaced = "P" THEN <<"A", "R">> ELSE <<"P", "A">>

OwnerSet(v) == {Owners(v)[1], Owners(v)[2]}

Frame(r, write, primary, retry) ==
    [req |-> r, write |-> write, primary |-> primary, retry |-> retry]

TypeOK ==
    /\ kind \in [Reqs -> Kinds \cup {"none"}]
    /\ next \in 1..(MaxReqs + 1)
    /\ latest \in Reqs \cup {None}
    /\ st \in [Reqs -> {"none", "deferred", "sent", "primary", "rerun",
                        "done"}]
    /\ dview \in [Reqs -> {"old", "new"}]
    /\ ver \in [Nodes -> 0..MaxReqs]
    /\ gate \in [Reqs -> {"none", "open", "done"}]
    /\ displaced \in {"none", "P", "R"}
    /\ view \in {"old", "new"}
    /\ closed \in {"open", "closed", "cut"}

Init ==
    /\ kind = [r \in Reqs |-> "none"]
    /\ next = 1
    /\ latest = None
    /\ inline = [r \in Reqs |-> FALSE]
    /\ released = [r \in Reqs |-> TRUE]
    /\ st = [r \in Reqs |-> "none"]
    /\ waits = [r \in Reqs |-> {}]
    /\ after = [r \in Reqs |-> {}]
    /\ dview = [r \in Reqs |-> "old"]
    /\ legs = [r \in Reqs |-> {}]
    /\ queue = [n \in Nodes |-> <<>>]
    /\ ver = [n \in Nodes |-> 0]
    /\ vretry = [n \in Nodes |-> FALSE]
    /\ gate = [r \in Reqs |-> "none"]
    /\ sup = [r \in Reqs |-> FALSE]
    /\ refused = [r \in Reqs |-> FALSE]
    /\ replied = [r \in Reqs |-> FALSE]
    /\ displaced = "none"
    /\ view = "old"
    /\ draining = FALSE
    /\ closed = "open"
    /\ overtaken = FALSE
    /\ late = FALSE

(* Whether a kind registers with a signal that waits for its replica leg. *)
Ordered(k) ==
    \/ k = "incr" /\ RESULT_ORDER
    \/ k = "del"
    \/ k = "expire" /\ EXPIRE_ORDER

(* The owners a kind sends its first frames to by the ring in force: the *)
(* primary alone for a read and for the kinds whose replica leg comes     *)
(* after the primary.                                                     *)
FirstLegs(k) ==
    IF k = "get" \/ k \in AfterPrimary THEN {Owners(view)[1]}
                                        ELSE OwnerSet(view)

(* Appends a frame of request r, of kind k, to each of nodes' queues;     *)
(* primary names the node that is its primary leg.                        *)
Enqueue(q, nodes, r, k, primary, retry) ==
    [n \in Nodes |->
       IF n \in nodes
         THEN Append(q[n], Frame(r, k \in Writes, n = primary, retry))
         ELSE q[n]]

(* A request's signal is released once its frames are enqueued, except a *)
(* touch's with SIGNAL_AT_ENQUEUE off (released once its legs are in) and *)
(* the ordered kinds' (released by Result).                               *)
ReleasesAtEnqueue(k) ==
    ~Ordered(k) /\ (k /= "touch" \/ SIGNAL_AT_ENQUEUE)

Pending == {latest} \ ({None} \cup {q \in Reqs : released[q]})

Read(k) ==
    /\ next <= MaxReqs /\ ~draining
    /\ k \in Kinds
    /\ LET r == next
           pend == Pending
           inl == k = "incr" /\ RESULT_ORDER /\ \A q \in pend : inline[q]
           registers == pend /= {} \/ Ordered(k)
           defer == pend /= {} /\ ~inl
       IN
         /\ kind' = [kind EXCEPT ![r] = k]
         /\ next' = r + 1
         /\ latest' = IF registers THEN r ELSE latest
         /\ inline' = [inline EXCEPT ![r] = inl]
         /\ released' = [released EXCEPT ![r] =
                           ~registers \/ (~defer /\ ReleasesAtEnqueue(k))]
         /\ st' = [st EXCEPT ![r] = IF defer THEN "deferred" ELSE "sent"]
         /\ waits' = [waits EXCEPT ![r] = IF defer THEN pend ELSE {}]
         /\ after' = [after EXCEPT ![r] = IF inl THEN pend ELSE {}]
         /\ dview' = [dview EXCEPT ![r] = view]
         /\ legs' = [legs EXCEPT ![r] = IF defer THEN {} ELSE FirstLegs(k)]
         /\ queue' = IF defer THEN queue
                     ELSE Enqueue(queue, FirstLegs(k), r, k, Owners(view)[1],
                                  FALSE)
         /\ gate' = [gate EXCEPT ![r] =
                       IF k \in AfterPrimary /\ Ordered(k) THEN "open"
                                                           ELSE "none"]
         /\ sup' = IF k \in Writes
                     THEN [g \in Reqs |-> sup[g] \/ gate[g] = "open"]
                     ELSE sup
    /\ UNCHANGED <<ver, vretry, refused, replied, displaced, view, draining,
                   closed, overtaken, late>>

Dispatch(r) ==
    /\ st[r] = "deferred"
    /\ \A q \in waits[r] : released[q]
    /\ st' = [st EXCEPT ![r] = "sent"]
    /\ dview' = [dview EXCEPT ![r] = view]
    /\ legs' = [legs EXCEPT ![r] = FirstLegs(kind[r])]
    /\ queue' = Enqueue(queue, FirstLegs(kind[r]), r, kind[r],
                        Owners(view)[1], FALSE)
    /\ released' = [released EXCEPT ![r] =
                      released[r] \/ ReleasesAtEnqueue(kind[r])]
    /\ UNCHANGED <<kind, next, latest, inline, waits, after, ver, vretry,
                   gate, sup, refused, replied, displaced, view, draining,
                   closed, overtaken, late>>

(* A frame a node answers W. A primary's W re-runs the request over the  *)
(* refreshed ring, on its primary for a read and on every owner          *)
(* otherwise, as a retry (for an i/k/x, a delete or an expiring touch in  *)
(* Rerun); a replica's W leaves a follow-up to send.                      *)
Refused(n, f) ==
    LET r == f.req
        again == IF kind[r] = "get" THEN {Owners("new")[1]}
                 ELSE OwnerSet("new")
        popped == [queue EXCEPT ![n] = Tail(queue[n])]
    IN
    IF f.primary /\ ~f.retry /\ kind[r] \in AfterPrimary
      THEN /\ queue' = popped
           /\ legs' = [legs EXCEPT ![r] = legs[r] \ {n}]
           /\ st' = [st EXCEPT ![r] = "rerun"]
           /\ UNCHANGED <<refused, released, view>>
    ELSE IF f.primary /\ ~f.retry
      THEN /\ view' = "new"
           /\ queue' = Enqueue(popped, again, r, kind[r], Owners("new")[1],
                               TRUE)
           /\ legs' = [legs EXCEPT ![r] = (legs[r] \ {n}) \cup again]
           /\ released' = [released EXCEPT ![r] = TRUE]
           /\ UNCHANGED <<st, refused>>
      ELSE /\ queue' = popped
           /\ legs' = [legs EXCEPT ![r] = legs[r] \ {n}]
           /\ refused' = IF f.write /\ ~f.retry
                           THEN [refused EXCEPT ![r] = TRUE] ELSE refused
           /\ UNCHANGED <<st, released, view>>

Applied(n, f) ==
    LET r == f.req IN
    /\ queue' = [queue EXCEPT ![n] = Tail(queue[n])]
    /\ legs' = [legs EXCEPT ![r] = legs[r] \ {n}]
    /\ st' = IF f.primary /\ ~f.retry /\ kind[r] \in AfterPrimary
                /\ st[r] = "sent"
               THEN [st EXCEPT ![r] = "primary"] ELSE st
    /\ released' = IF kind[r] = "touch" /\ ~SIGNAL_AT_ENQUEUE
                      /\ legs[r] = {n}
                     THEN [released EXCEPT ![r] = TRUE] ELSE released
    /\ UNCHANGED <<refused, view>>

Apply(n) ==
    /\ queue[n] /= <<>>
    /\ LET f == Head(queue[n]) IN
         /\ IF n = displaced THEN Refused(n, f) ELSE Applied(n, f)
         /\ IF f.write /\ n /= displaced
              THEN /\ ver' = [ver EXCEPT ![n] = f.req]
                   /\ vretry' = [vretry EXCEPT ![n] = f.retry]
                   /\ overtaken' = (overtaken \/ ver[n] > f.req)
                   /\ late' = \/ late
                              \/ ver[n] > f.req /\ (f.retry \/ vretry[n])
              ELSE UNCHANGED <<ver, vretry, overtaken, late>>
    /\ UNCHANGED <<kind, next, latest, inline, waits, after, dview, gate, sup,
                   replied, displaced, draining, closed>>

(* The owners a request's replica leg goes to: an i/k/x's replicas by the *)
(* ring it was dispatched by, a delete's or an expiring touch's other     *)
(* owners by the ring in force.                                           *)
ResultLegs(r) ==
    IF kind[r] = "incr" THEN {Owners(dview[r])[2]}
    ELSE OwnerSet(view) \ {Owners(dview[r])[1]}

Result(r) ==
    /\ st[r] = "primary"
    /\ AFTER_WAITS => \A q \in after[r] : released[q]
    /\ st' = [st EXCEPT ![r] = "done"]
    /\ legs' = [legs EXCEPT ![r] = legs[r] \cup ResultLegs(r)]
    /\ queue' = Enqueue(queue, ResultLegs(r), r, kind[r], "none", FALSE)
    /\ released' = [released EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<kind, next, latest, inline, waits, after, dview, ver,
                   vretry, gate, sup, refused, replied, displaced, view,
                   draining, closed, overtaken, late>>

(* An i/k/x, a delete or an expiring touch whose primary answered W: once *)
(* the earlier results it was sent inline behind are enqueued, its signal *)
(* is released and it is re-run on every owner of the refreshed ring.    *)
Rerun(r) ==
    /\ st[r] = "rerun"
    /\ AFTER_WAITS => \A q \in after[r] : released[q]
    /\ view' = "new"
    /\ queue' = Enqueue(queue, OwnerSet("new"), r, kind[r], Owners("new")[1],
                        TRUE)
    /\ legs' = [legs EXCEPT ![r] = legs[r] \cup OwnerSet("new")]
    /\ st' = [st EXCEPT ![r] = "done"]
    /\ released' = [released EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<kind, next, latest, inline, waits, after, dview, ver,
                   vretry, gate, sup, refused, replied, displaced, draining,
                   closed, overtaken, late>>

FollowUp(r) ==
    /\ refused[r]
    /\ refused' = [refused EXCEPT ![r] = FALSE]
    /\ view' = "new"
    /\ IF gate[r] /= "none" /\ FOLLOW_UP_GATE
         THEN /\ gate' = [gate EXCEPT ![r] = "done"]
              /\ queue' = IF sup[r] THEN queue
                          ELSE [queue EXCEPT !["A"] =
                                  Append(queue["A"],
                                         Frame(r, TRUE, FALSE, FALSE))]
         ELSE /\ gate' = [gate EXCEPT ![r] =
                            IF gate[r] = "none" THEN "none" ELSE "done"]
              /\ queue' = [queue EXCEPT !["A"] =
                             Append(queue["A"],
                                    Frame(r, TRUE, FALSE, gate[r] = "none"))]
    /\ UNCHANGED <<kind, next, latest, inline, released, st, waits, after,
                   dview, legs, ver, vretry, sup, replied, displaced,
                   draining, closed, overtaken, late>>

Displace(n) ==
    /\ n \in DISPLACE /\ displaced = "none"
    /\ displaced' = n
    /\ UNCHANGED <<kind, next, latest, inline, released, st, waits, after,
                   dview, legs, queue, ver, vretry, gate, sup, refused,
                   replied, view, draining, closed, overtaken, late>>

Refresh ==
    /\ displaced /= "none" /\ view = "old"
    /\ view' = "new"
    /\ UNCHANGED <<kind, next, latest, inline, released, st, waits, after,
                   dview, legs, queue, ver, vretry, gate, sup, refused,
                   replied, displaced, draining, closed, overtaken, late>>

Answered(r) ==
    /\ kind[r] /= "none"
    /\ legs[r] = {}
    /\ st[r] \in IF kind[r] \in AfterPrimary THEN {"done"} ELSE {"sent"}

Reply(r) ==
    /\ ~replied[r] /\ Answered(r)
    /\ \A q \in 1..(r - 1) : replied[q]
    /\ replied' = [replied EXCEPT ![r] = TRUE]
    /\ UNCHANGED <<kind, next, latest, inline, released, st, waits, after,
                   dview, legs, queue, ver, vretry, gate, sup, refused,
                   displaced, view, draining, closed, overtaken, late>>

Drain ==
    /\ DRAIN /\ ~draining
    /\ draining' = TRUE
    /\ UNCHANGED <<kind, next, latest, inline, released, st, waits, after,
                   dview, legs, queue, ver, vretry, gate, sup, refused,
                   replied, displaced, view, closed, overtaken, late>>

Taken == {r \in Reqs : kind[r] /= "none"}

Close ==
    /\ draining /\ closed = "open"
    /\ \A r \in Taken : replied[r]
    /\ closed' = "closed"
    /\ UNCHANGED <<kind, next, latest, inline, released, st, waits, after,
                   dview, legs, queue, ver, vretry, gate, sup, refused,
                   replied, displaced, view, draining, overtaken, late>>

Cut ==
    /\ draining /\ closed = "open"
    /\ closed' = "cut"
    /\ UNCHANGED <<kind, next, latest, inline, released, st, waits, after,
                   dview, legs, queue, ver, vretry, gate, sup, refused,
                   replied, displaced, view, draining, overtaken, late>>

Progress ==
    \/ \E k \in Kinds : Read(k)
    \/ \E r \in Reqs : Dispatch(r) \/ Result(r) \/ Rerun(r) \/ FollowUp(r)
                       \/ Reply(r)
    \/ \E n \in Nodes : Apply(n) \/ Displace(n)
    \/ Refresh \/ Drain

Next == Progress \/ Close \/ Cut

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

(* A node never applies a write of the connection older than the one it  *)
(* already holds, unless one of the two came by a retry, outside the      *)
(* order.                                                                 *)
InOrder == overtaken => late

(* The same without the exception; expected to be violated.               *)
InOrderStrict == ~overtaken

(* The order holds a request no longer than its frames need: a request    *)
(* whose replica leg does not wait for the primary releases the key once  *)
(* its frames are enqueued.                                               *)
HeldOnlyToEnqueue ==
    \A r \in Reqs :
        kind[r] \notin AfterPrimary /\ st[r] = "sent" => released[r]

(* No wait is left stuck: when no step but closing is left, every request *)
(* the reader took has been answered.                                     *)
NoneLeftWaiting ==
    ~ENABLED Progress => \A r \in Taken : replied[r]

=============================================================================
