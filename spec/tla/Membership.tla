----------------------------- MODULE Membership -----------------------------
(***************************************************************************)
(* One key while the membership changes: discovery's published members,  *)
(* each node's own view of them, joins (transfer, forward, promotion,     *)
(* abandon, joining again), kills, heartbeat silences and evictions,      *)
(* nodes coming back after an eviction, and the re-replication pass a     *)
(* survivor runs when its view loses a member.                            *)
(*                                                                         *)
(* What each action stands for in the code (src/server.rs,                *)
(* src/bin/nanocached-discovery.rs):                                       *)
(*                                                                         *)
(*   StartOp / ApplyLeg  a client write fanned out to the owners by its   *)
(*                 node list; a node that owns the key by neither its own *)
(*                 view nor the list discovery publishes answers W, and   *)
(*                 the client refreshes and sends the write to the owners *)
(*                 it has not reached yet.                                *)
(*   StartJoin     discovery's migrate request: every old owner the key   *)
(*                 moves away from starts forwarding to the joiner. A     *)
(*                 joiner whose earlier attempt was abandoned clears its  *)
(*                 cache first (CLEAR_ON_REJOIN).                          *)
(*   Transfer      run_migration: a put-if-absent copy from one source;   *)
(*                 a displaced source marks its copy dead, and the source *)
(*                 takes the members with the joiner as its own view.     *)
(*   Promote       discovery adds the joiner to the published members.    *)
(*   Abandon       the join is given up (migration timeout, the joiner's  *)
(*                 connection, a source evicted): marks restored,         *)
(*                 forwards stopped, the sources' views put back.         *)
(*   Adopt         a node takes the members from a heartbeat ack, unless  *)
(*                 it forwards for a join still in progress. A            *)
(*                 joiner appearing confirms its join (dead copies are    *)
(*                 swept, and the forward stops if the join displaced an  *)
(*                 owner: the join fence); a member gone starts the       *)
(*                 re-replication pass on the highest-ranked surviving    *)
(*                 old owner, and that node mirrors the client writes it  *)
(*                 accepts to the promoted owners until the window closes.*)
(*   Confirm       close_join_window: the promoted joiner's fence asks a  *)
(*                 member (K) to close its window, and the member         *)
(*                 confirms the join as Adopt would, before it adopts the *)
(*                 members.                                               *)
(*   PassSend      run_rereplication: a put-if-absent copy to a promoted  *)
(*                 owner. With PASS_STOPS_ON_SILENCE a node discovery may *)
(*                 have evicted sends nothing (the code stops after 12 s  *)
(*                 without an ack, inside the 15 s liveness; here, once  *)
(*                 it is no longer a member).                             *)
(*   Silence / Evict / Resume  heartbeats stop reaching discovery, which  *)
(*                 evicts the node; when its heartbeats arrive again,     *)
(*                 discovery answers G, and the node clears its cache and *)
(*                 starts over as a new node.                             *)
(*   Kill          the process ends.                                       *)
(*                                                                         *)
(* Left out: everything JoinHandoff.tla covers about the join's ordering   *)
(* (a transfer copy read before a delete and landing after it, lagging     *)
(* forwards, tombstones), the joiner holding client writes while members  *)
(* confirm the join, decommission, lingering joiners,                     *)
(* clears, TTLs, the ownership reclaim pass, discovery replicas, and a     *)
(* write whose owner is down when it starts (a client starts a write only  *)
(* when every owner on its list is running).                               *)
(*                                                                         *)
(* One membership change at a time: a join or a kill that starts before    *)
(* the previous change has played out (Settled) sets overlapped, as        *)
(* docs/architecture.html accepts what overlapping changes leave. A        *)
(* heartbeat silence can come at any time, during a join or a re-          *)
(* replication pass.                                                       *)
(*                                                                         *)
(* Timing is not modelled; every timeout is a nondeterministic step. Two   *)
(* orderings that depend on timing the model does not have set the history *)
(* flag untimed, and the invariants leave such behaviours out. A           *)
(* membership step (a join starting, promoted or abandoned, a silence,     *)
(* kill, eviction or return, a node adopting the members, a window         *)
(* closing) taken while a write is in flight (not Landed): a write's legs  *)
(* land within milliseconds, though the join fence, left out here, holds   *)
(* writes for up to 2 s across the confirmation; the transfer and the re-  *)
(* replication pass do race the writes. An eviction while a member in      *)
(* contact has not adopted the published members (not Adopted): a          *)
(* heartbeat comes every 5 s and an eviction takes a 15 s silence.         *)
(* Configurations add CONSTRAINT Timed so that TLC does not explore past   *)
(* either flag.                                                            *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Members0, Joiners, R, MaxOps, MaxChanges,
          CLEAR_ON_REJOIN, PASS_STOPS_ON_SILENCE

Nodes == Members0 \cup Joiners

(* Node names are strings; for the one key, a name earlier in Names       *)
(* ranks higher.                                                          *)
Names == <<"a", "b", "c", "d", "e", "f">>

ASSUME /\ Members0 \cap Joiners = {}
       /\ Nodes \subseteq {Names[i] : i \in 1..Len(Names)}
       /\ R \in Nat \ {0}

None    == "none"
Absent  == 0
Initial == 1
Vals    == 1..(MaxOps + 1)
Kinds   == {"set", "del"}

Rank(n) == CHOOSE i \in 1..Len(Names) : Names[i] = n

(* Rendezvous hashing for one key: the owners are the R best-ranked.      *)
Owners(S) == {n \in S : Cardinality({m \in S : Rank(m) < Rank(n)}) < R}

First(S) == CHOOSE n \in S : \A m \in S : Rank(n) <= Rank(m)

VARIABLES
    members,  \* what discovery publishes
    evicted,  \* the names discovery evicted (it answers them G)
    alive,    \* [Nodes -> BOOLEAN]: the process runs
    contact,  \* [Nodes -> BOOLEAN]: its heartbeats reach discovery
    status,   \* [Nodes -> {"member", "joining", "abandoned", "out"}]
    view,     \* [Nodes -> SUBSET Nodes]: the members the node adopted
    store,    \* [Nodes -> Vals \cup {Absent}]
    marked,   \* [Nodes -> BOOLEAN]: dead-copy mark
    fwd,      \* [Nodes -> Nodes \cup {None}]: joiner it forwards to
    pass,     \* [Nodes -> SUBSET Nodes]: re-replication sends to make
    mirror,   \* [Nodes -> SUBSET Nodes]: promoted owners it mirrors to
    joiner,   \* the join in progress, or None
    ring,     \* the members when it started
    xfer,     \* sources that have not sent their copy yet
    cview,    \* the client's node list
    ops, legs, sent, cur, final,
    swallowed, \* history: a leg of the last write was refused W and the
               \* refreshed list named no owner it had not been sent to
    orphaned, \* history: a node discovery had evicted, not yet told so,
              \* served a leg of the last write
    leftover, \* [Nodes -> BOOLEAN]: a client write released the node's
              \* dead-copy mark, so its copy lives until the reclaim pass
    revived,  \* [Nodes -> BOOLEAN]: such a copy made its node an owner
              \* again, and no write has reached it since
    untimed,  \* history: an ordering that depends on timing (see the header)
    overlapped, \* history: a change started before the last played out
    changes   \* membership changes so far (kills, silences, joins)

vars == <<members, evicted, alive, contact, status, view, store, marked,
          fwd, pass, mirror, joiner, ring, xfer, cview, ops, legs, sent,
          cur, final, swallowed, orphaned, leftover, revived, changes,
          untimed, overlapped>>

Msg(kind, val) == [kind |-> kind, val |-> val]

Landed == legs = {}

(* A node that starts over takes a new membership token: what it had      *)
(* queued is gone, and what others address to its old token is refused.  *)
Retoken(targets, n) ==
    [m \in Nodes |-> IF m = n THEN {} ELSE targets[m] \ {n}]

(* Every member in contact has adopted the published members: heartbeats *)
(* come every 5 s, an eviction takes a 15 s silence.                      *)
Adopted == \A m \in members : alive[m] /\ contact[m] => view[m] = members

(* The previous change has played out: every running node is in contact  *)
(* and has adopted the members, no pass, mirror or forward is open, and   *)
(* the client has the published list.                                     *)
Settled ==
    /\ joiner = None
    /\ cview = members
    /\ members \subseteq {n \in Nodes : alive[n]}
    /\ \A n \in Nodes : alive[n] =>
         /\ contact[n]
         /\ status[n] = "member" => view[n] = members
         /\ pass[n] = {} /\ mirror[n] = {} /\ fwd[n] = None

Result(op) == IF op.kind = "set" THEN op.val ELSE Absent

TypeOK ==
    /\ members \subseteq Nodes /\ evicted \subseteq Nodes
    /\ alive \in [Nodes -> BOOLEAN] /\ contact \in [Nodes -> BOOLEAN]
    /\ status \in [Nodes -> {"member", "joining", "abandoned", "out"}]
    /\ view \in [Nodes -> SUBSET Nodes]
    /\ store \in [Nodes -> Vals \cup {Absent}]
    /\ marked \in [Nodes -> BOOLEAN]
    /\ fwd \in [Nodes -> Nodes \cup {None}]
    /\ pass \in [Nodes -> SUBSET Nodes] /\ mirror \in [Nodes -> SUBSET Nodes]
    /\ joiner \in Nodes \cup {None}
    /\ ring \subseteq Nodes /\ xfer \subseteq Nodes
    /\ cview \subseteq Nodes
    /\ ops \in 0..MaxOps /\ legs \subseteq Nodes /\ sent \subseteq Nodes
    /\ cur \in [kind : Kinds, val : Vals] /\ final \in Vals \cup {Absent}
    /\ swallowed \in BOOLEAN /\ orphaned \in BOOLEAN
    /\ leftover \in [Nodes -> BOOLEAN] /\ revived \in [Nodes -> BOOLEAN]
    /\ untimed \in BOOLEAN /\ overlapped \in BOOLEAN
    /\ changes \in 0..MaxChanges

Init ==
    /\ members = Members0
    /\ evicted = {}
    /\ alive = [n \in Nodes |-> TRUE]
    /\ contact = [n \in Nodes |-> TRUE]
    /\ status = [n \in Nodes |-> IF n \in Members0 THEN "member" ELSE "out"]
    /\ view = [n \in Nodes |-> IF n \in Members0 THEN Members0 ELSE {}]
    /\ store = [n \in Nodes |->
                 IF n \in Owners(Members0) THEN Initial ELSE Absent]
    /\ marked = [n \in Nodes |-> FALSE]
    /\ fwd = [n \in Nodes |-> None]
    /\ pass = [n \in Nodes |-> {}]
    /\ mirror = [n \in Nodes |-> {}]
    /\ joiner = None /\ ring = {} /\ xfer = {}
    /\ cview = Members0
    /\ ops = 0 /\ legs = {} /\ sent = {}
    /\ cur = Msg("set", Initial) /\ final = Initial
    /\ swallowed = FALSE /\ orphaned = FALSE
    /\ leftover = [n \in Nodes |-> FALSE]
    /\ revived = [n \in Nodes |-> FALSE]
    /\ untimed = FALSE /\ overlapped = FALSE
    /\ changes = 0

-----------------------------------------------------------------------------
(* A node serves the key if it owns it by its own view, or, asking        *)
(* discovery before refusing, by the published members.                  *)
Serves(n) ==
    /\ status[n] = "member"
    /\ \/ n \in Owners(view[n])
       \/ contact[n] /\ n \in Owners(members)

StartOp(kind) ==
    /\ legs = {}
    /\ ops < MaxOps
    /\ Owners(cview) /= {}
    /\ \A n \in Owners(cview) : alive[n]
    /\ LET op == Msg(kind, ops + 2) IN
         /\ cur' = op
         /\ final' = Result(op)
    /\ legs' = Owners(cview)
    /\ sent' = Owners(cview)
    /\ swallowed' = FALSE
    /\ orphaned' = FALSE
    /\ ops' = ops + 1
    /\ UNCHANGED <<members, evicted, alive, contact, status, view, store,
                 marked, fwd, pass, mirror, joiner, ring, xfer, cview,
                 leftover, revived, changes, untimed, overlapped>>

(* A served leg is applied, forwarded to a joiner and mirrored to the     *)
(* owners a pass promoted; both go in unconditionally, and a forward that *)
(* changes something on a node with a mirror open is relayed through it.  *)
ApplyLeg(n) ==
    /\ n \in legs
    /\ IF ~alive[n]
         THEN /\ legs' = legs \ {n}
              /\ UNCHANGED <<store, marked, cview, sent, swallowed, orphaned,
                           leftover, revived>>
         ELSE IF Serves(n)
           THEN LET forwards == {fwd[n]} \ {None}
                    relays   == {f \in forwards : store[f] /= Result(cur)}
                    copies   == forwards \cup mirror[n]
                                \cup UNION {mirror[f] : f \in relays}
                    written  == {n} \cup {m \in copies : alive[m]}
                IN
                /\ store' = [m \in Nodes |->
                               IF m \in written THEN Result(cur) ELSE store[m]]
                /\ revived' = [m \in Nodes |-> revived[m] /\ m \notin written]
                /\ marked' = [marked EXCEPT ![n] = FALSE]
                /\ leftover' = [leftover EXCEPT ![n] = @ \/ marked[n]]
                /\ legs' = legs \ {n}
                /\ orphaned' = (orphaned \/ n \notin members)
                /\ UNCHANGED <<cview, sent, swallowed>>
           ELSE /\ cview' = members
                /\ legs' = (legs \ {n}) \cup (Owners(members) \ sent)
                /\ sent' = sent \cup Owners(members)
                /\ swallowed' = (swallowed \/ Owners(members) \subseteq sent)
                /\ UNCHANGED <<store, marked, orphaned, leftover, revived>>
    /\ UNCHANGED <<members, evicted, alive, contact, status, view, fwd, pass,
                 mirror, joiner, ring, xfer, ops, cur, final, changes,
                 untimed, overlapped>>

Refresh ==
    /\ cview /= members
    /\ cview' = members
    /\ UNCHANGED <<members, evicted, alive, contact, status, view, store,
                 marked, fwd, pass, mirror, joiner, ring, xfer, ops, legs,
                 sent, cur, final, swallowed, orphaned, leftover, revived,
                 changes, untimed, overlapped>>

-----------------------------------------------------------------------------
StartJoin(j) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ overlapped' = (overlapped \/ ~Settled)
    /\ joiner = None
    /\ changes < MaxChanges
    /\ alive[j] /\ contact[j]
    /\ status[j] \in {"out", "abandoned"}
    /\ j \notin members
    /\ LET sources == IF j \in Owners(members \cup {j})
                        THEN {s \in Owners(members) : alive[s]} ELSE {}
       IN /\ xfer' = sources
          /\ fwd' = [s \in Nodes |-> IF s \in sources THEN j ELSE fwd[s]]
    /\ store' = IF status[j] = "abandoned" /\ CLEAR_ON_REJOIN
                  THEN [store EXCEPT ![j] = Absent] ELSE store
    /\ pass' = Retoken(pass, j)
    /\ mirror' = Retoken(mirror, j)
    /\ joiner' = j
    /\ ring' = members
    /\ status' = [status EXCEPT ![j] = "joining"]
    /\ changes' = changes + 1
    /\ UNCHANGED <<members, evicted, alive, contact, view, marked, cview, ops,
                 legs, sent, cur, final, swallowed, orphaned, leftover,
                 revived>>

Transfer(s) ==
    /\ joiner /= None
    /\ s \in xfer
    /\ alive[s]
    /\ LET lands == store[s] /= Absent /\ store[joiner] = Absent IN
         /\ store' = IF lands THEN [store EXCEPT ![joiner] = store[s]]
                              ELSE store
         /\ revived' = IF lands THEN [revived EXCEPT ![joiner] = revived[s]]
                                ELSE revived
    /\ marked' = [marked EXCEPT ![s] =
                    store[s] /= Absent /\ s \notin Owners(ring \cup {joiner})]
    /\ view' = [view EXCEPT ![s] = ring \cup {joiner}]
    /\ xfer' = xfer \ {s}
    /\ UNCHANGED <<members, evicted, alive, contact, status, fwd, pass,
                 mirror, joiner, ring, cview, ops, legs, sent, cur, final,
                 swallowed, orphaned, leftover, changes, untimed, overlapped>>

Promote ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ joiner /= None
    /\ xfer = {}
    /\ alive[joiner] /\ contact[joiner]
    /\ members' = members \cup {joiner}
    /\ status' = [status EXCEPT ![joiner] = "member"]
    /\ view' = [view EXCEPT ![joiner] = members \cup {joiner}]
    /\ joiner' = None
    /\ ring' = {}
    /\ UNCHANGED <<evicted, alive, contact, store, marked, fwd, pass, mirror,
                 xfer, cview, ops, legs, sent, cur, final, swallowed,
                 orphaned, leftover, revived, changes, overlapped>>

AbandonEffects ==
    /\ status' = [status EXCEPT ![joiner] = "abandoned"]
    /\ marked' = [s \in Nodes |->
                    IF fwd[s] = joiner THEN FALSE ELSE marked[s]]
    /\ leftover' = [s \in Nodes |->
                      IF fwd[s] = joiner THEN FALSE ELSE leftover[s]]
    /\ fwd' = [s \in Nodes |-> IF fwd[s] = joiner THEN None ELSE fwd[s]]
    /\ view' = [s \in Nodes |->
                  IF s \in ring /\ view[s] = ring \cup {joiner} THEN ring
                  ELSE view[s]]
    /\ joiner' = None
    /\ ring' = {}
    /\ xfer' = {}

Abandon ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ joiner /= None
    /\ AbandonEffects
    /\ UNCHANGED <<members, evicted, alive, contact, store, pass,
                 mirror, cview, ops, legs, sent, cur, final, swallowed,
                 orphaned, revived, changes, overlapped>>

-----------------------------------------------------------------------------
Adopt(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ contact[n]
    /\ status[n] = "member"
    /\ n \in members
    /\ ~(joiner /= None /\ fwd[n] = joiner)
    /\ view[n] /= members \/ fwd[n] \in members
    /\ LET old       == view[n]
           confirms  == fwd[n] /= None /\ fwd[n] \in members
           survivors == Owners(old) \cap members
           promoted  == Owners(members) \ Owners(old)
           passes    == old \ members /= {} /\ n \in survivors
                        /\ n = First(survivors)
       IN /\ fwd' = IF confirms /\ Cardinality(members) > R
                      THEN [fwd EXCEPT ![n] = None] ELSE fwd
          /\ store' = IF confirms /\ marked[n]
                        THEN [store EXCEPT ![n] = Absent] ELSE store
          /\ marked' = IF confirms THEN [marked EXCEPT ![n] = FALSE]
                                   ELSE marked
          /\ pass' = IF passes THEN [pass EXCEPT ![n] = @ \cup promoted]
                                ELSE pass
          /\ mirror' = IF passes THEN [mirror EXCEPT ![n] = @ \cup promoted]
                         ELSE mirror
          /\ revived' = [revived EXCEPT ![n] =
                           @ \/ (leftover[n] /\ n \in Owners(members))]
    /\ view' = [view EXCEPT ![n] = members]
    /\ UNCHANGED <<members, evicted, alive, contact, status, joiner, ring,
                 xfer, cview, ops, legs, sent, cur, final, swallowed,
                 orphaned, leftover, changes, overlapped>>

Confirm(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n]
    /\ fwd[n] /= None /\ fwd[n] \in members
    /\ fwd' = IF Cardinality(members) > R THEN [fwd EXCEPT ![n] = None] ELSE fwd
    /\ store' = IF marked[n] THEN [store EXCEPT ![n] = Absent] ELSE store
    /\ marked' = [marked EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<members, evicted, alive, contact, status, view, pass,
                 mirror, joiner, ring, xfer, cview, ops, legs, sent, cur,
                 final, swallowed, orphaned, leftover, revived, changes,
                 overlapped>>

PassSend(n, t) ==
    /\ t \in pass[n]
    /\ alive[n]
    /\ PASS_STOPS_ON_SILENCE => n \in members
    /\ LET lands == alive[t] /\ store[n] /= Absent /\ store[t] = Absent IN
         /\ store' = IF lands THEN [store EXCEPT ![t] = store[n]] ELSE store
         /\ revived' = IF lands THEN [revived EXCEPT ![t] = revived[n]]
                                 ELSE revived
    /\ pass' = [pass EXCEPT ![n] = @ \ {t}]
    /\ UNCHANGED <<members, evicted, alive, contact, status, view, marked,
                 fwd, mirror, joiner, ring, xfer, cview, ops, legs, sent, cur,
                 final, swallowed, orphaned, leftover, changes, untimed,
                 overlapped>>

(* A join that displaced no owner (into fewer than R members) keeps the   *)
(* forward past the confirmation: a client with the older list writes     *)
(* only to the old owners, and the forward is how the write reaches the   *)
(* joiner. It ends once clients have the new list.                         *)
CloseForward(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ fwd[n] \in members
    /\ Cardinality(members) <= R
    /\ view[n] = members
    /\ cview = members
    /\ fwd' = [fwd EXCEPT ![n] = None]
    /\ UNCHANGED <<members, evicted, alive, contact, status, view, store,
                 marked, pass, mirror, joiner, ring, xfer, cview, ops, legs,
                 sent, cur, final, swallowed, orphaned, leftover, revived,
                 changes, overlapped>>

(* The mirror runs past the pass until clients have the new list.         *)
CloseMirror(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ mirror[n] /= {}
    /\ pass[n] = {}
    /\ cview = members
    /\ mirror' = [mirror EXCEPT ![n] = {}]
    /\ UNCHANGED <<members, evicted, alive, contact, status, view, store,
                 marked, fwd, pass, joiner, ring, xfer, cview, ops, legs,
                 sent, cur, final, swallowed, orphaned, leftover, revived,
                 changes, overlapped>>

-----------------------------------------------------------------------------
Silence(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ contact[n]
    /\ changes < MaxChanges
    /\ contact' = [contact EXCEPT ![n] = FALSE]
    /\ changes' = changes + 1
    /\ UNCHANGED <<members, evicted, alive, status, view, store, marked, fwd,
                 pass, mirror, joiner, ring, xfer, cview, ops, legs, sent,
                 cur, final, swallowed, orphaned, leftover, revived,
                 overlapped>>

Kill(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ overlapped' = (overlapped \/ ~Settled)
    /\ alive[n]
    /\ changes < MaxChanges
    /\ alive' = [alive EXCEPT ![n] = FALSE]
    /\ contact' = [contact EXCEPT ![n] = FALSE]
    /\ changes' = changes + 1
    /\ UNCHANGED <<members, evicted, status, view, store, marked, fwd, pass,
                 mirror, joiner, ring, xfer, cview, ops, legs, sent, cur,
                 final, swallowed, orphaned, leftover, revived>>

(* An eviction of one of the join's sources abandons the join.            *)
Evict(n) ==
    /\ untimed' = (untimed \/ ~Landed \/ ~Adopted)
    /\ n \in members
    /\ ~contact[n]
    /\ members' = members \ {n}
    /\ evicted' = evicted \cup {n}
    /\ IF joiner /= None /\ n \in ring
         THEN AbandonEffects
         ELSE UNCHANGED <<status, marked, leftover, fwd, view, joiner, ring,
                          xfer>>
    /\ UNCHANGED <<alive, contact, store, pass, mirror, cview, ops,
                 legs, sent, cur, final, swallowed, orphaned, revived,
                 changes, overlapped>>

Resume(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ ~contact[n]
    /\ contact' = [contact EXCEPT ![n] = TRUE]
    /\ IF n \in evicted /\ n \notin members /\ status[n] = "member"
         THEN /\ status' = [status EXCEPT ![n] = "out"]
              /\ store' = [store EXCEPT ![n] = Absent]
              /\ view' = [view EXCEPT ![n] = {}]
              /\ marked' = [marked EXCEPT ![n] = FALSE]
              /\ leftover' = [leftover EXCEPT ![n] = FALSE]
              /\ fwd' = [fwd EXCEPT ![n] = None]
              /\ pass' = Retoken(pass, n)
              /\ mirror' = Retoken(mirror, n)
         ELSE UNCHANGED <<status, store, view, marked, leftover, fwd, pass,
                          mirror>>
    /\ UNCHANGED <<members, evicted, alive, joiner, ring, xfer, cview, ops,
                 legs, sent, cur, final, swallowed, orphaned, revived,
                 changes, overlapped>>

Next ==
    \/ \E k \in Kinds : StartOp(k)
    \/ \E n \in Nodes : ApplyLeg(n)
    \/ Refresh
    \/ \E j \in Nodes : StartJoin(j)
    \/ \E s \in Nodes : Transfer(s)
    \/ Promote \/ Abandon
    \/ \E n \in Nodes : Adopt(n) \/ Confirm(n) \/ CloseMirror(n)
                        \/ CloseForward(n)
                        \/ Silence(n) \/ Kill(n)
                        \/ Evict(n) \/ Resume(n)
    \/ \E n, t \in Nodes : PassSend(n, t)

Spec == Init /\ [][Next]_vars

(* For model checking: past a step real timing rules out, or a change     *)
(* that overlapped the last one, a behaviour is not explored further     *)
(* (the invariants exclude it anyway).                                    *)
Timed == ~untimed /\ ~overlapped

-----------------------------------------------------------------------------
(* Nothing is in flight and the last change has played out.             *)
Quiescent == Landed /\ Settled

Checked == Quiescent /\ ~untimed /\ ~overlapped

NotStale(n) == store[n] \in {final, Absent}

(* Every owner serves what the last write left, or nothing: a key whose  *)
(* last copy was lost is a miss (accepted), but an older value or a       *)
(* deleted key coming back is not. Three cases are left out; each has a   *)
(* configuration below that shows it happens.                             *)
OwnersNotStale ==
    Checked /\ ~swallowed /\ ~orphaned =>
        \A n \in Owners(members) : revived[n] \/ NotStale(n)

(* Accepted (docs/architecture.html): a refused replica leg the refresh   *)
(* does not resolve leaves the key on the owners it reached until its    *)
(* next write.                                                            *)
WithSwallowedLegs ==
    Checked /\ ~orphaned =>
        \A n \in Owners(members) : revived[n] \/ NotStale(n)

(* Accepted (docs/architecture.html): a displaced copy whose dead-copy    *)
(* mark a rewrite released lives until the reclaim pass, and an eviction *)
(* that makes its node an owner again inside the grace serves it and     *)
(* hands it on (a re-replication pass, a later join's transfer).         *)
WithRevivedCopies ==
    Checked /\ ~swallowed /\ ~orphaned =>
        \A n \in Owners(members) : NotStale(n)

(* Not listed as accepted: a write a node acknowledges after discovery   *)
(* evicted it, before it learns of the eviction (cut off from discovery, *)
(* reachable by a client whose node list is older), reaches neither the *)
(* owners discovery publishes nor the node once it starts over.          *)
WithOrphanedWrites ==
    Checked /\ ~swallowed =>
        \A n \in Owners(members) : revived[n] \/ NotStale(n)

=============================================================================
