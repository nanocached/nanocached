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
(*                 cache first (CLEAR_ON_REJOIN). A member registered     *)
(*                 while the join runs becomes a source too (Register).   *)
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
(* Left out: everything CopyLifecycle.tla covers about the join's ordering *)
(* (a transfer copy read before a delete and landing after it, lagging     *)
(* forwards, tombstones), the joiner holding client writes while members  *)
(* confirm the join, decommission, lingering joiners, clears, TTLs, the   *)
(* ownership reclaim pass (but see STEPWISE), discovery replicas, and a    *)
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
(*                                                                         *)
(* Three flags let trace checks follow the code more closely; the model   *)
(* checking configurations keep them off.                                  *)
(*   STEPWISE    steps the code takes apart are apart: a confirmed join's *)
(*               dead copies are swept later (Sweep), each source starts  *)
(*               forwarding once discovery's migrate request reaches it   *)
(*               (GetM), an evicted node heard again starts over only     *)
(*               once discovery's G reaches it (StartOver), or is         *)
(*               registered once its next announce does (Reregister), a   *)
(*               mirrored write lands later, in order (MirrorLand), a     *)
(*               forward can wait until the next one replaces it, the     *)
(*               join is cancelled or the joiner evicted (unsent), a      *)
(*               pass opens its mirror window when its run starts, after  *)
(*               the adopt (OpenPass), and a node whose silence ended is  *)
(*               in contact once its next heartbeat reaches discovery     *)
(*               (Wake). A pass whose roster fetch discovery refuses does *)
(*               not run: the members its change started from are parked  *)
(*               (Park) for the next run on the node, a later change's    *)
(*               pass or the rerun the next acknowledged heartbeat queues *)
(*               (TakeOver). That run sends by the roster it fetched      *)
(*               (Fetch), to the owners its members promote over the      *)
(*               parked ones: one that started over before the fetch      *)
(*               too, and not one that has since or that the roster       *)
(*               lacks, either of which leaves the changes parked.        *)
(*               Discovery cancels an abandoned join                      *)
(*               only at the                                              *)
(*               sources it still has registered: such a source goes on  *)
(*               forwarding until the cancel reaches it (CancelLands),    *)
(*               and one cut off from it until the joiner drops the       *)
(*               attempt. A pass copy also lands on a copy a              *)
(*               confirmed join left dead, before the sweep removes it.   *)
(*               It also lets the ownership reclaim pass                  *)
(*               remove a copy the node does not own (Reclaim), and reads *)
(*               a silence as one of heartbeats only, as the simulation's *)
(*               is. A node serves by the newest list it got from         *)
(*               discovery too (listed), which an evicted node goes on    *)
(*               doing until discovery's G reaches it.                    *)
(*   REREGISTER  a node heard again after its eviction is registered as  *)
(*               it is, with no G, when no member stayed in contact      *)
(*               since its eviction, and is told G when one was, evicted *)
(*               since or not (discovery's announce_needs_rejoin).       *)
(*   FLIP_PASS   a source whose own view still lists a member discovery  *)
(*               dropped runs a re-replication pass when the join's      *)
(*               transfer moves it to the post-join ring (run_migration's *)
(*               join-flip trigger), as Adopt does for an eviction; a     *)
(*               member that is no source of the key does too (FlipView). *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS Members0, Joiners, R, MaxOps, MaxChanges,
          CLEAR_ON_REJOIN, PASS_STOPS_ON_SILENCE, STEPWISE, REREGISTER,
          FLIP_PASS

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
    unsent,   \* [Nodes -> BOOLEAN]: STEPWISE, the last write it forwarded
              \* there has not arrived
    pass,     \* [Nodes -> SUBSET Nodes]: re-replication sends to make
    mirror,   \* [Nodes -> SUBSET Nodes]: promoted owners it mirrors to
    joiner,   \* the join in progress, or None
    ring,     \* the members when it started; one registered since is only in
              \* members, which loses none while the join runs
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
    changes,  \* membership changes so far (kills, silences, joins)
    sweep,    \* [Nodes -> BOOLEAN]: STEPWISE, a confirmed join released the
              \* node's dead copy to the sweep
    mrecv,    \* STEPWISE: sources the join's migrate request has not reached
    mq,       \* [Nodes -> [Nodes -> Seq]]: STEPWISE, the values a node has
              \* queued to mirror to each target
    stayed,   \* [Nodes -> SUBSET Nodes]: REREGISTER, the members at the
              \* node's eviction and not evicted since
    broke,    \* [Nodes -> SUBSET Nodes]: REREGISTER, those of them that were
              \* out of contact at the eviction or have gone silent since
    heard,    \* [Nodes -> SUBSET Nodes]: REREGISTER, the members at the
              \* node's eviction that were in contact then or have been
              \* since, evicted ones included
    due,      \* [Nodes -> SUBSET [ring, to]]: STEPWISE, the passes whose run
              \* has not opened the mirror window: the members each one's
              \* change started from and the owners it promoted
    parked,   \* [Nodes -> SUBSET SUBSET Nodes]: STEPWISE, the members the
              \* changes of passes that could not run started from
    fresh,    \* [Nodes -> SUBSET Nodes]: STEPWISE, the nodes on the roster
              \* the node last fetched for a pass that have not started over
              \* since
    waking,   \* [Nodes -> BOOLEAN]: STEPWISE, its silence has ended but its
              \* next heartbeat has not reached discovery yet
    listed,   \* [Nodes -> BOOLEAN]: STEPWISE, the node owns the key by the
              \* newest list it got from discovery, adopted or not
    cancel,   \* [Nodes -> Nodes \cup {None}]: STEPWISE, the abandoned joiner
              \* whose cancel (X) is on its way to the node
    keep      \* [Nodes -> BOOLEAN]: STEPWISE, the node forwards for a join
              \* that displaced no owner (into fewer than R members), whose
              \* window outlives the confirmation until its grace ends

vars == <<members, evicted, alive, contact, status, view, store, marked, fwd,
          unsent, pass, mirror, joiner, ring, xfer, cview, ops, legs, sent,
          cur, final, swallowed, orphaned, leftover, revived, changes,
          untimed, overlapped, sweep, mrecv, mq, stayed, keep, broke, heard,
          due, waking, listed, cancel, parked, fresh>>

Msg(kind, val) == [kind |-> kind, val |-> val]

Landed == legs = {}

(* A node that starts over takes a new membership token: what it had      *)
(* queued is gone, and what others address to its old token is refused.  *)
Retoken(targets, n) ==
    [m \in Nodes |-> IF m = n THEN {} ELSE targets[m] \ {n}]

RetokenDue(n) ==
    [m \in Nodes |->
       IF m = n THEN {} ELSE {[d EXCEPT !.to = @ \ {n}] : d \in due[m]}]

Stale(n) == [m \in Nodes |-> fresh[m] \ {n}]

(* A node that starts over: what others queued to mirror to it is       *)
(* refused, and what it had queued is gone.                               *)
DropTarget(q, n) ==
    [m \in Nodes |->
       IF m = n THEN [t \in Nodes |-> <<>>] ELSE [q[m] EXCEPT ![n] = <<>>]]

(* A node sends a target one write at a time, and a newer one replaces a  *)
(* write still waiting (TargetQueue::push). It goes behind that write if  *)
(* it has left, or waits in the queue of an earlier mirror window. A      *)
(* trace shows neither, so the model allows both.                         *)
Queue(q, val, replaces) ==
    IF replaces THEN [q EXCEPT ![Len(q)] = val] ELSE Append(q, val)

(* A window closes only once what it forwarded has arrived, or cannot:    *)
(* the joiner's process has ended, or discovery does not list it.         *)
Delivered(n) == unsent[n] => ~alive[fwd[n]] \/ fwd[n] \notin members

(* A pass starts for the owners a ring change promoted. With STEPWISE its *)
(* run opens the mirror window and sends later (OpenPass), as the code's  *)
(* spawned run does once any earlier run has stopped.                     *)
PassStarts(n, old, passes, promoted) ==
    IF passes /\ STEPWISE
      THEN /\ due' = [due EXCEPT ![n] = @ \cup
                       {[ring |-> old, to |-> promoted]}]
           /\ UNCHANGED <<pass, mirror>>
      ELSE /\ pass' = IF passes THEN [pass EXCEPT ![n] = @ \cup promoted]
                                ELSE pass
           /\ mirror' = IF passes THEN [mirror EXCEPT ![n] = @ \cup promoted]
                                  ELSE mirror
           /\ UNCHANGED due

(* The owners node n sends to when it heals from the members a parked     *)
(* change started from to the members after (rereplication_targets): the  *)
(* ones after promotes, if n owned the key before and is a member after.  *)
Heals(n, before, after) ==
    IF n \in Owners(before) /\ n \in after
      THEN Owners(after) \ Owners(before) ELSE {}

Owed(n, after) == UNION {Heals(n, before, after) : before \in parked[n]}

(* The members before and after the join in progress, as member s has     *)
(* them (migration_rings): those the join started with, and s itself,     *)
(* which discovery may have registered since (hand_off_from_late_member). *)
Before(s) == ring \cup {s}
After(s)  == Before(s) \cup {joiner}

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
         /\ pass[n] = {} /\ mirror[n] = {} /\ fwd[n] = None /\ due[n] = {}
         /\ \A t \in Nodes : mq[n][t] = <<>>
         /\ ~sweep[n] /\ cancel[n] = None
    /\ mrecv = {}

Result(op) == IF op.kind = "set" THEN op.val ELSE Absent

TypeOK ==
    /\ members \subseteq Nodes /\ evicted \subseteq Nodes
    /\ alive \in [Nodes -> BOOLEAN] /\ contact \in [Nodes -> BOOLEAN]
    /\ status \in [Nodes -> {"member", "joining", "abandoned", "out"}]
    /\ view \in [Nodes -> SUBSET Nodes]
    /\ store \in [Nodes -> Vals \cup {Absent}]
    /\ marked \in [Nodes -> BOOLEAN]
    /\ fwd \in [Nodes -> Nodes \cup {None}] /\ unsent \in [Nodes -> BOOLEAN]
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
    /\ sweep \in [Nodes -> BOOLEAN] /\ mrecv \subseteq Nodes
    /\ stayed \in [Nodes -> SUBSET Nodes] /\ keep \in [Nodes -> BOOLEAN]
    /\ broke \in [Nodes -> SUBSET Nodes]
    /\ heard \in [Nodes -> SUBSET Nodes]
    /\ due \in [Nodes -> SUBSET [ring : SUBSET Nodes, to : SUBSET Nodes]]
    /\ parked \in [Nodes -> SUBSET SUBSET Nodes]
    /\ fresh \in [Nodes -> SUBSET Nodes]
    /\ waking \in [Nodes -> BOOLEAN] /\ listed \in [Nodes -> BOOLEAN]
    /\ cancel \in [Nodes -> Nodes \cup {None}]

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
    /\ fwd = [n \in Nodes |-> None] /\ unsent = [n \in Nodes |-> FALSE]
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
    /\ sweep = [n \in Nodes |-> FALSE] /\ mrecv = {}
    /\ mq = [n \in Nodes |-> [t \in Nodes |-> <<>>]]
    /\ stayed = [n \in Nodes |-> {}]
    /\ keep = [n \in Nodes |-> FALSE] /\ broke = [n \in Nodes |-> {}]
    /\ heard = [n \in Nodes |-> {}]
    /\ due = [n \in Nodes |-> {}] /\ waking = [n \in Nodes |-> FALSE]
    /\ listed = [n \in Nodes |-> STEPWISE /\ n \in Owners(Members0)]
    /\ cancel = [n \in Nodes |-> None]
    /\ parked = [n \in Nodes |-> {}]
    /\ fresh = [n \in Nodes |-> {}]

-----------------------------------------------------------------------------
(* A node serves the key if it owns it by its own view, or, asking        *)
(* discovery before refusing, by the published members.                  *)
(* STEPWISE: it goes by the newest list it got, by a heartbeat or by      *)
(* asking (GetList), which need not be the published one: an evicted node *)
(* goes on serving a key that list gives it.                              *)
OwnsByLists(n) == n \in Owners(view[n]) \/ listed[n]

Serves(n) ==
    /\ status[n] = "member"
    /\ \/ OwnsByLists(n)
       \/ ~STEPWISE /\ contact[n] /\ n \in Owners(members)

(* STEPWISE: node n gets a list with other members than its last one. It  *)
(* may not adopt it: while it forwards for a pending join it does not.   *)
GetList(n, list) ==
    /\ STEPWISE
    /\ alive[n]
    /\ listed' = [listed EXCEPT ![n] = n \in Owners(list)]
    /\ UNCHANGED <<cancel, waking, due, parked, fresh, broke, heard, keep,
                   sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, store, marked, fwd, unsent, pass,
                   mirror, joiner, ring, xfer, cview, ops, legs, sent, cur,
                   final, swallowed, orphaned, leftover, revived, changes,
                   untimed, overlapped>>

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
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, store, marked, fwd, unsent, pass,
                   mirror, joiner, ring, xfer, cview, leftover, revived,
                   changes, untimed, overlapped>>

(* The promoted owners node n mirrors a write to: those that still own    *)
(* the key by the members it has adopted, as a join inside the window can *)
(* displace one (rereplication_targets_for_hashed).                       *)
Mirrors(n) == {m \in mirror[n] : m \in Owners(view[n])}

(* A served leg is applied, forwarded to a joiner and mirrored to the     *)
(* owners a pass promoted; both go in unconditionally, and a forward that *)
(* changes something on a node with a mirror open is relayed through it.  *)
(* STEPWISE: a forward still waiting is replaced by the next one          *)
(* (TargetQueue::push), or revoked when the join is cancelled or the      *)
(* joiner evicted.                                                        *)
ApplyLeg(n) ==
    /\ n \in legs
    /\ IF ~alive[n]
         THEN /\ legs' = legs \ {n}
              /\ UNCHANGED <<store, marked, cview, sent, swallowed, orphaned,
                             leftover, revived, mq, unsent>>
         ELSE IF Serves(n)
           THEN \E waits \in IF STEPWISE /\ fwd[n] /= None THEN BOOLEAN
                             ELSE {FALSE} :
                LET forwards == IF waits THEN {} ELSE {fwd[n]} \ {None}
                    relays   == {f \in forwards : store[f] /= Result(cur)}
                    direct   == IF STEPWISE THEN {} ELSE Mirrors(n)
                    copies   == forwards \cup direct
                                \cup UNION {Mirrors(f) : f \in relays}
                    written  == {n} \cup {m \in copies : alive[m]}
                    later    == IF STEPWISE THEN {m \in Mirrors(n) : alive[m]}
                                ELSE {}
                IN
                /\ \E replaces \in SUBSET {m \in later : mq[n][m] /= <<>>} :
                     mq' = IF later = {} THEN mq
                           ELSE [mq EXCEPT ![n] = [m \in Nodes |->
                                   IF m \notin later THEN @[m]
                                   ELSE Queue(@[m], Result(cur),
                                              m \in replaces)]]
                /\ unsent' = [unsent EXCEPT ![n] = waits]
                /\ store' = [m \in Nodes |->
                               IF m \in written THEN Result(cur) ELSE store[m]]
                /\ revived' = [m \in Nodes |-> revived[m] /\ m \notin written]
                /\ marked' = [m \in Nodes |-> marked[m] /\ m \notin written]
                /\ leftover' = [m \in Nodes |->
                                  leftover[m] \/ (m \in written /\ marked[m])]
                /\ legs' = legs \ {n}
                /\ orphaned' = (orphaned \/ n \notin members)
                /\ UNCHANGED <<cview, sent, swallowed>>
           ELSE /\ cview' = members
                /\ legs' = (legs \ {n}) \cup (Owners(members) \ sent)
                /\ sent' = sent \cup Owners(members)
                /\ swallowed' = (swallowed \/ Owners(members) \subseteq sent)
                /\ UNCHANGED <<store, marked, orphaned, leftover, revived,
                               mq, unsent>>
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, stayed, members, evicted, alive,
                   contact, status, view, fwd, pass, mirror, joiner, ring,
                   xfer, ops, cur, final, changes, untimed, overlapped>>

Refresh ==
    /\ cview /= members
    /\ cview' = members
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, store, marked, fwd, unsent, pass,
                   mirror, joiner, ring, xfer, ops, legs, sent, cur, final,
                   swallowed, orphaned, leftover, revived, changes, untimed,
                   overlapped>>

-----------------------------------------------------------------------------
StartJoin(j) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ overlapped' = (overlapped \/ ~Settled)
    /\ joiner = None
    /\ changes < MaxChanges
    /\ alive[j] /\ contact[j]
    /\ status[j] = "out" \/ (status[j] = "abandoned" /\ ~STEPWISE)
    /\ j \notin members
    /\ \A s \in Nodes : alive[s] => cancel[s] /= j
    /\ LET sources == IF j \in Owners(members \cup {j})
                        THEN {s \in Owners(members) : alive[s]} ELSE {}
       IN /\ xfer' = sources
          /\ fwd' = IF STEPWISE
                    THEN [s \in Nodes |-> IF fwd[s] = j THEN None ELSE fwd[s]]
                    ELSE [s \in Nodes |-> IF s \in sources THEN j ELSE fwd[s]]
          /\ unsent' = [s \in Nodes |-> unsent[s] /\ fwd[s] /= j]
          /\ mrecv' = IF STEPWISE THEN sources ELSE {}
    /\ store' = IF status[j] = "abandoned" /\ CLEAR_ON_REJOIN
                  THEN [store EXCEPT ![j] = Absent] ELSE store
    /\ pass' = Retoken(pass, j)
    /\ mirror' = Retoken(mirror, j)
    /\ due' = RetokenDue(j)
    /\ parked' = [parked EXCEPT ![j] = {}]
    /\ fresh' = IF STEPWISE THEN fresh ELSE Stale(j)
    /\ mq' = DropTarget(mq, j)
    /\ joiner' = j
    /\ ring' = members
    /\ status' = [status EXCEPT ![j] = "joining"]
    /\ changes' = changes + 1
    /\ listed' = [listed EXCEPT ![j] = FALSE]
    /\ UNCHANGED <<cancel, waking, broke, heard, keep, sweep, stayed,
                   members, evicted, alive, contact, view, marked, cview,
                   ops, legs, sent, cur, final, swallowed, orphaned,
                   leftover, revived>>

Transfer(s) ==
    /\ joiner /= None
    /\ s \in xfer
    /\ s \notin mrecv
    /\ alive[s]
    /\ LET lands == store[s] /= Absent /\ store[joiner] = Absent IN
         /\ store' = IF lands THEN [store EXCEPT ![joiner] = store[s]]
                              ELSE store
         /\ revived' = IF lands THEN [revived EXCEPT ![joiner] = revived[s]]
                                ELSE revived
    /\ marked' = [marked EXCEPT ![s] =
                    store[s] /= Absent /\ s \notin Owners(After(s))]
    /\ view' = [view EXCEPT ![s] = After(s)]
    /\ xfer' = xfer \ {s}
    /\ LET old       == view[s]
           new       == After(s)
           survivors == Owners(old) \cap new
           passes    == FLIP_PASS /\ old \ new /= {}
                        /\ s \in survivors /\ s = First(survivors)
           promoted  == Owners(new) \ Owners(old)
       IN PassStarts(s, old, passes, promoted)
    /\ UNCHANGED <<parked, fresh, cancel, listed, waking, broke, heard, keep,
                   sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, fwd, unsent, joiner, ring, cview, ops,
                   legs, sent, cur, final, swallowed, orphaned, leftover,
                   changes, untimed, overlapped>>

(* FLIP_PASS: a member that is no source of this key takes the join's    *)
(* migrate request for its other keys all the same, and moves to the     *)
(* post-join ring as a source does, with the same pass.                   *)
FlipView(n) ==
    /\ FLIP_PASS
    /\ joiner /= None
    /\ n \in members /\ n \notin xfer /\ n \notin mrecv /\ cancel[n] = None
    /\ alive[n] /\ status[n] = "member"
    /\ view[n] /= After(n)
    /\ view' = [view EXCEPT ![n] = After(n)]
    /\ LET old       == view[n]
           new       == After(n)
           survivors == Owners(old) \cap new
           passes    == old \ new /= {} /\ n \in survivors
                        /\ n = First(survivors)
           promoted  == Owners(new) \ Owners(old)
       IN PassStarts(n, old, passes, promoted)
    /\ UNCHANGED <<parked, fresh, cancel, listed, waking, broke, heard, keep,
                   sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, store, marked, fwd, unsent, joiner, ring,
                   xfer, cview, ops, legs, sent, cur, final, swallowed,
                   orphaned, leftover, revived, changes, untimed,
                   overlapped>>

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
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, evicted, alive, contact,
                   store, marked, fwd, unsent, pass, mirror, xfer, cview,
                   ops, legs, sent, cur, final, swallowed, orphaned,
                   leftover, revived, changes, overlapped>>

(* STEPWISE: discovery sends its cancel (X) to the sources it still has  *)
(* registered, not to one evicted, gone (the one whose eviction abandons *)
(* the join) included; such a source goes on with its part of the join   *)
(* until its window closes (CloseCutOff) or the joiner drops the attempt *)
(* and its token changes (DropAttempt). A source it is sent to goes on   *)
(* until it arrives (CancelLands).                                        *)
Told(s, gone) == s \in members /\ s /= gone

CancelOwed(s) ==
    fwd[s] = joiner \/ (s \in members /\ view[s] = After(s))

AbandonEffects(gone) ==
    /\ status' = [status EXCEPT ![joiner] = "abandoned"]
    /\ IF STEPWISE
         THEN /\ cancel' = [s \in Nodes |->
                             IF CancelOwed(s) /\ Told(s, gone) THEN joiner
                             ELSE cancel[s]]
              /\ UNCHANGED <<marked, leftover, fwd, unsent, view>>
         ELSE /\ marked' = [s \in Nodes |->
                             IF fwd[s] = joiner THEN FALSE ELSE marked[s]]
              /\ leftover' = [s \in Nodes |->
                               IF fwd[s] = joiner THEN FALSE ELSE leftover[s]]
              /\ fwd' = [s \in Nodes |->
                          IF fwd[s] = joiner THEN None ELSE fwd[s]]
              /\ view' = [s \in Nodes |->
                           IF s \in members /\ view[s] = After(s)
                             THEN Before(s) ELSE view[s]]
              /\ UNCHANGED <<cancel, unsent>>
    /\ joiner' = None
    /\ ring' = {}
    /\ xfer' = {}
    /\ mrecv' = {}

Abandon ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ joiner /= None
    /\ AbandonEffects(None)
    /\ UNCHANGED <<listed, waking, due, parked, fresh, broke, heard, keep,
                   sweep, mq, stayed, members, evicted, alive, contact,
                   store, pass, mirror, cview, ops, legs, sent, cur, final,
                   swallowed, orphaned, revived, changes, overlapped>>

(* STEPWISE: discovery's cancel of an abandoned join reaches source s,    *)
(* which restores its marks, stops forwarding and puts its view back.    *)
CancelLands(s) ==
    /\ STEPWISE
    /\ alive[s] /\ cancel[s] /= None
    /\ LET forwards == fwd[s] = cancel[s] IN
         /\ marked' = [marked EXCEPT ![s] = @ /\ ~forwards]
         /\ leftover' = [leftover EXCEPT ![s] = @ /\ ~forwards]
         /\ fwd' = [fwd EXCEPT ![s] = IF forwards THEN None ELSE @]
         /\ unsent' = [unsent EXCEPT ![s] = @ /\ ~forwards]
    /\ view' = [view EXCEPT ![s] = @ \ {cancel[s]}]
    /\ cancel' = [cancel EXCEPT ![s] = None]
    /\ UNCHANGED <<listed, waking, due, parked, fresh, broke, heard, keep,
                   sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, store, pass, mirror, joiner, ring, xfer,
                   cview, ops, legs, sent, cur, final, swallowed, orphaned,
                   revived, changes, untimed, overlapped>>

-----------------------------------------------------------------------------
Adopt(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ contact[n]
    /\ status[n] = "member"
    /\ n \in members
    /\ ~(joiner /= None /\ fwd[n] = joiner) /\ cancel[n] = None
    /\ view[n] /= members \/ fwd[n] \in members
    /\ LET old       == view[n]
           confirms  == fwd[n] /= None /\ fwd[n] \in members
           survivors == Owners(old) \cap members
           promoted  == Owners(members) \ Owners(old)
           passes    == old \ members /= {} /\ n \in survivors
                        /\ n = First(survivors)
           closes    == confirms /\ (IF STEPWISE THEN ~keep[n]
                                                 ELSE Cardinality(members) > R)
           evicts    == STEPWISE /\ fwd[n] /= None /\ fwd[n] \notin members
                        /\ status[fwd[n]] /= "abandoned"
           ends      == closes \/ evicts
       IN /\ ends => Delivered(n)
          /\ fwd' = IF ends THEN [fwd EXCEPT ![n] = None] ELSE fwd
          /\ unsent' = IF ends THEN [unsent EXCEPT ![n] = FALSE] ELSE unsent
          /\ store' = IF confirms /\ marked[n] /\ ~STEPWISE
                        THEN [store EXCEPT ![n] = Absent] ELSE store
          /\ marked' = IF confirms /\ ~STEPWISE
                         THEN [marked EXCEPT ![n] = FALSE] ELSE marked
          /\ sweep' = IF confirms /\ STEPWISE /\ marked[n]
                        THEN [sweep EXCEPT ![n] = TRUE] ELSE sweep
          /\ PassStarts(n, old, passes, promoted)
          /\ revived' = [revived EXCEPT ![n] =
                           @ \/ (leftover[n] /\ n \in Owners(members))]
    /\ view' = [view EXCEPT ![n] = members]
    /\ UNCHANGED <<parked, fresh, cancel, listed, waking, broke, heard, keep,
                   mrecv, mq, stayed, members, evicted, alive, contact,
                   status, joiner, ring, xfer, cview, ops, legs, sent, cur,
                   final, swallowed, orphaned, leftover, changes,
                   overlapped>>

Confirm(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n]
    /\ fwd[n] /= None /\ fwd[n] \in members
    /\ LET closes == IF STEPWISE THEN ~keep[n] ELSE Cardinality(members) > R
       IN /\ closes => Delivered(n)
          /\ fwd' = IF closes THEN [fwd EXCEPT ![n] = None] ELSE fwd
          /\ unsent' = IF closes THEN [unsent EXCEPT ![n] = FALSE] ELSE unsent
    /\ store' = IF marked[n] /\ ~STEPWISE
                  THEN [store EXCEPT ![n] = Absent] ELSE store
    /\ marked' = IF STEPWISE THEN marked ELSE [marked EXCEPT ![n] = FALSE]
    /\ sweep' = IF STEPWISE /\ marked[n]
                  THEN [sweep EXCEPT ![n] = TRUE] ELSE sweep
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, mrecv, mq, stayed, members, evicted, alive, contact,
                   status, view, pass, mirror, joiner, ring, xfer, cview,
                   ops, legs, sent, cur, final, swallowed, orphaned,
                   leftover, revived, changes, overlapped>>

(* With STEPWISE the pass's put-if-absent copy also lands on a dead       *)
(* (marked) copy once the join that marked it is confirmed, as the cache  *)
(* then counts one absent, and releases its mark; until then the target   *)
(* still serves the key, and refuses the copy.                            *)
(* A key the join in flight took from the target is marked again at once *)
(* (mark_if_join_took), under the lock that orders it before any write.  *)
PassLands(n, t) ==
    /\ alive[t] /\ store[n] /= Absent
    /\ store[t] = Absent \/ (STEPWISE /\ marked[t] /\ sweep[t])

JoinTook(t) ==
    /\ joiner /= None /\ fwd[t] = joiner
    /\ t \notin Owners(After(t))

PassSend(n, t) ==
    /\ t \in pass[n]
    /\ alive[n]
    /\ PASS_STOPS_ON_SILENCE => n \in members
    /\ LET lands == PassLands(n, t) IN
         /\ store' = IF lands THEN [store EXCEPT ![t] = store[n]] ELSE store
         /\ revived' = IF lands THEN [revived EXCEPT ![t] = revived[n]]
                                 ELSE revived
         /\ marked' = IF STEPWISE /\ lands /\ marked[t] /\ ~JoinTook(t)
                        THEN [marked EXCEPT ![t] = FALSE] ELSE marked
    /\ pass' = [pass EXCEPT ![n] = @ \ {t}]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, fwd, unsent, mirror, joiner, ring,
                   xfer, cview, ops, legs, sent, cur, final, swallowed,
                   orphaned, leftover, changes, untimed, overlapped>>

(* A join that displaced no owner (into fewer than R members) keeps the   *)
(* forward past the confirmation: a client with the older list writes     *)
(* only to the old owners, and the forward is how the write reaches the   *)
(* joiner. It ends once clients have the new list.                         *)
CloseForward(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ fwd[n] \in members
    /\ IF STEPWISE
         THEN keep[n]
         ELSE Cardinality(members) <= R /\ view[n] = members /\ cview = members
    /\ Delivered(n)
    /\ fwd' = [fwd EXCEPT ![n] = None]
    /\ unsent' = [unsent EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, store, marked, pass, mirror,
                   joiner, ring, xfer, cview, ops, legs, sent, cur, final,
                   swallowed, orphaned, leftover, revived, changes,
                   overlapped>>

(* The mirror runs past the pass until clients have the new list. With   *)
(* STEPWISE it ends as in the code, 60 s after the pass, whatever list    *)
(* the clients have.                                                      *)
CloseMirror(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ mirror[n] /= {}
    /\ pass[n] = {}
    /\ cview = members \/ STEPWISE
    /\ mirror' = [mirror EXCEPT ![n] = {}]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, store, marked, fwd, unsent, pass,
                   joiner, ring, xfer, cview, ops, legs, sent, cur, final,
                   swallowed, orphaned, leftover, revived, changes,
                   overlapped>>

-----------------------------------------------------------------------------
Silence(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ (contact[n] \/ waking[n])
    /\ changes < MaxChanges
    /\ contact' = [contact EXCEPT ![n] = FALSE]
    /\ waking' = [waking EXCEPT ![n] = FALSE]
    /\ changes' = changes + 1
    /\ broke' = [x \in Nodes |->
                   IF n \in stayed[x] THEN broke[x] \cup {n} ELSE broke[x]]
    /\ UNCHANGED <<cancel, listed, due, parked, fresh, heard, stayed, keep,
                   sweep, mrecv, mq, members, evicted, alive, status, view,
                   store, marked, fwd, unsent, pass, mirror, joiner, ring, xfer,
                   cview, ops, legs, sent, cur, final, swallowed, orphaned,
                   leftover, revived, overlapped>>

Kill(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ overlapped' = (overlapped \/ ~Settled)
    /\ alive[n]
    /\ changes < MaxChanges
    /\ alive' = [alive EXCEPT ![n] = FALSE]
    /\ contact' = [contact EXCEPT ![n] = FALSE]
    /\ waking' = [waking EXCEPT ![n] = FALSE]
    /\ changes' = changes + 1
    /\ UNCHANGED <<cancel, listed, due, parked, fresh, broke, heard, stayed,
                   keep, sweep, mrecv, mq, members, evicted, status, view,
                   store, marked, fwd, unsent, pass, mirror, joiner, ring,
                   xfer, cview, ops, legs, sent, cur, final, swallowed,
                   orphaned, leftover, revived>>

(* An eviction during a join abandons it, that of a member registered     *)
(* since it started included.                                             *)
Evict(n) ==
    /\ untimed' = (untimed \/ ~Landed \/ ~Adopted)
    /\ n \in members
    /\ ~contact[n]
    /\ members' = members \ {n}
    /\ evicted' = evicted \cup {n}
    /\ stayed' = [m \in Nodes |->
                   IF m = n THEN members \ {n} ELSE stayed[m] \ {n}]
    /\ broke' = [broke EXCEPT ![n] = {m \in members \ {n} : ~contact[m]}]
    /\ heard' = [heard EXCEPT ![n] =
                   IF REREGISTER THEN {m \in members \ {n} : contact[m]}
                     ELSE {}]
    /\ IF joiner /= None
         THEN AbandonEffects(n)
         ELSE UNCHANGED <<cancel, status, marked, leftover, fwd, unsent, view,
                          joiner, ring, xfer, mrecv>>
    /\ UNCHANGED <<listed, waking, due, parked, fresh, keep, sweep, mq, alive,
                   contact, store, pass, mirror, cview, ops, legs, sent, cur,
                   final, swallowed, orphaned, revived, changes, overlapped>>

(* What a node told G does: it starts over as a new node.                *)
StartOverEffects(n) ==
    /\ status' = [status EXCEPT ![n] = "out"]
    /\ store' = [store EXCEPT ![n] = Absent]
    /\ view' = [view EXCEPT ![n] = {}]
    /\ marked' = [marked EXCEPT ![n] = FALSE]
    /\ leftover' = [leftover EXCEPT ![n] = FALSE]
    /\ fwd' = [fwd EXCEPT ![n] = None]
    /\ unsent' = [unsent EXCEPT ![n] = FALSE]
    /\ pass' = Retoken(pass, n)
    /\ mirror' = Retoken(mirror, n)
    /\ due' = RetokenDue(n)
    /\ parked' = [parked EXCEPT ![n] = {}]
    /\ fresh' = Stale(n)
    /\ mq' = DropTarget(mq, n)
    /\ sweep' = [sweep EXCEPT ![n] = FALSE]
    /\ listed' = [listed EXCEPT ![n] = FALSE]
    /\ cancel' = [cancel EXCEPT ![n] = None]

EvictedMember(n) == n \in evicted /\ n \notin members /\ status[n] = "member"

(* Discovery registers it as it is when no member went on without it:    *)
(* every member that stayed since the eviction is silent, or has been     *)
(* (how long it was silent decides in the code; the model allows both).   *)
Reregisters(n) ==
    /\ REREGISTER /\ EvictedMember(n)
    /\ \A m \in stayed[n] : ~contact[m] \/ m \in broke[n]

(* A member registered while a join runs is sent the join's migrate       *)
(* request too, and is a source of it if it owned the key beside the      *)
(* members the join started with.                                         *)
Register(n) ==
    /\ members' = members \cup {n}
    /\ evicted' = evicted \ {n}
    /\ LET sources == IF /\ joiner /= None
                         /\ n \in Owners(Before(n)) /\ joiner \in Owners(After(n))
                        THEN {n} ELSE {}
       IN /\ xfer' = xfer \cup sources
          /\ mrecv' = IF STEPWISE THEN mrecv \cup sources ELSE mrecv
          /\ fwd' = [s \in Nodes |->
                      IF s \in sources /\ ~STEPWISE THEN joiner ELSE fwd[s]]

Resume(n) ==
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ ~contact[n] /\ ~waking[n]
    /\ IF STEPWISE
         THEN /\ waking' = [waking EXCEPT ![n] = TRUE]
              /\ UNCHANGED contact
         ELSE /\ contact' = [contact EXCEPT ![n] = TRUE]
              /\ UNCHANGED waking
    /\ IF Reregisters(n) /\ ~STEPWISE
         THEN /\ Register(n)
              /\ UNCHANGED <<due, parked, fresh, status, store, view, marked,
                             leftover, unsent, pass, mirror, mq, sweep,
                             listed, cancel>>
         ELSE /\ UNCHANGED <<members, evicted, xfer, mrecv>>
              /\ IF EvictedMember(n) /\ ~STEPWISE
                   THEN StartOverEffects(n)
                   ELSE UNCHANGED <<due, parked, fresh, status, store, view,
                                    marked, leftover, fwd, unsent, pass,
                                    mirror, mq, sweep, listed, cancel>>
    /\ UNCHANGED <<broke, heard, keep, alive, joiner, ring, cview, ops, legs,
                   sent, cur, final, swallowed, orphaned, revived, changes,
                   overlapped, stayed>>

(* STEPWISE: the next announce of an evicted node heard again reaches     *)
(* discovery, which registers it as it is.                                *)
Reregister(n) ==
    /\ STEPWISE
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ contact[n]
    /\ Reregisters(n)
    /\ Register(n)
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, alive, contact, status, view, store, marked, unsent,
                   pass, mirror, joiner, ring, cview, ops, legs, sent, cur,
                   final, swallowed, orphaned, leftover, revived, changes,
                   overlapped, sweep, mq, stayed>>

(* STEPWISE: discovery's G reaches an evicted node heard again. A member *)
(* heard since the eviction and then evicted itself is reason enough.     *)
StartOver(n) ==
    /\ STEPWISE
    /\ untimed' = (untimed \/ ~Landed)
    /\ alive[n] /\ contact[n]
    /\ EvictedMember(n) /\ (REREGISTER => stayed[n] \cup heard[n] /= {})
    /\ Delivered(n)
    /\ StartOverEffects(n)
    /\ UNCHANGED <<waking, broke, heard, keep, members, evicted, alive,
                   contact, joiner, ring, xfer, cview, ops, legs, sent, cur,
                   final, swallowed, orphaned, revived, changes, overlapped,
                   mrecv, stayed>>

(* STEPWISE: discovery's G reaches an abandoned joiner once its cancels   *)
(* have landed, whatever join runs by then. The joiner clears its cache   *)
(* under a new token (discard_unfinished_join), so a source discovery did *)
(* not cancel forwards to it no more.                                     *)
DropAttempt(n) ==
    /\ STEPWISE
    /\ alive[n] /\ status[n] = "abandoned"
    /\ \A s \in Nodes : alive[s] => cancel[s] /= n
    /\ status' = [status EXCEPT ![n] = "out"]
    /\ store' = IF CLEAR_ON_REJOIN THEN [store EXCEPT ![n] = Absent] ELSE store
    /\ fwd' = [s \in Nodes |-> IF fwd[s] = n THEN None ELSE fwd[s]]
    /\ unsent' = [s \in Nodes |-> unsent[s] /\ fwd[s] /= n]
    /\ pass' = Retoken(pass, n)
    /\ mirror' = Retoken(mirror, n)
    /\ due' = RetokenDue(n)
    /\ parked' = [parked EXCEPT ![n] = {}]
    /\ fresh' = Stale(n)
    /\ mq' = DropTarget(mq, n)
    /\ listed' = [listed EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<cancel, waking, broke, heard, keep, sweep, mrecv, stayed,
                   members, evicted, alive, contact, view, marked, joiner,
                   ring, xfer, cview, ops, legs, sent, cur, final, swallowed,
                   orphaned, leftover, revived, changes, untimed,
                   overlapped>>

(* STEPWISE: a source discovery did not cancel stops forwarding to the    *)
(* abandoned joiner on its own: its transfer fails, or its grace ends.    *)
CloseCutOff(s) ==
    /\ STEPWISE
    /\ alive[s] /\ fwd[s] /= None /\ cancel[s] /= fwd[s]
    /\ status[fwd[s]] = "abandoned"
    /\ fwd' = [fwd EXCEPT ![s] = None]
    /\ unsent' = [unsent EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, store, marked, pass, mirror,
                   joiner, ring, xfer, cview, ops, legs, sent, cur, final,
                   swallowed, orphaned, leftover, revived, changes, untimed,
                   overlapped>>

(* STEPWISE: the ownership reclaim pass removes a copy of a key the node  *)
(* owns neither by its own view, nor by the newest list it got, nor      *)
(* by the published members.                                              *)
Reclaim(n) ==
    /\ STEPWISE
    /\ alive[n] /\ status[n] = "member"
    /\ store[n] /= Absent /\ ~marked[n]
    /\ ~OwnsByLists(n) /\ n \notin Owners(members)
    /\ store' = [store EXCEPT ![n] = Absent]
    /\ leftover' = [leftover EXCEPT ![n] = FALSE]
    /\ revived' = [revived EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, sweep, mrecv, mq, stayed, members, evicted, alive,
                   contact, status, view, marked, fwd, unsent, pass, mirror,
                   joiner, ring, xfer, cview, ops, legs, sent, cur, final,
                   swallowed, orphaned, changes, untimed, overlapped>>

(* STEPWISE: the sweep removes a dead copy a confirmed join released.     *)
Sweep(n) ==
    /\ STEPWISE
    /\ alive[n] /\ sweep[n]
    /\ store' = IF marked[n] THEN [store EXCEPT ![n] = Absent] ELSE store
    /\ marked' = [marked EXCEPT ![n] = FALSE]
    /\ sweep' = [sweep EXCEPT ![n] = FALSE]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, members, evicted, alive, contact, status, view, fwd,
                   unsent, pass, mirror, joiner, ring, xfer, cview, ops,
                   legs, sent, cur, final, swallowed, orphaned, leftover,
                   revived, changes, untimed, overlapped, mrecv, mq, stayed>>

(* STEPWISE: the join's migrate request reaches source s, which starts   *)
(* forwarding to the joiner.                                              *)
GetM(s) ==
    /\ STEPWISE
    /\ s \in mrecv /\ joiner /= None /\ alive[s] /\ cancel[s] = None
    /\ Delivered(s)
    /\ fwd' = [fwd EXCEPT ![s] = joiner]
    /\ unsent' = [unsent EXCEPT ![s] = FALSE]
    /\ keep' = [keep EXCEPT ![s] = Cardinality(Before(s)) < R]
    /\ mrecv' = mrecv \ {s}
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   members, evicted, alive, contact, status, view, store,
                   marked, pass, mirror, joiner, ring, xfer, cview, ops,
                   legs, sent, cur, final, swallowed, orphaned, leftover,
                   revived, changes, untimed, overlapped, sweep, mq, stayed>>

(* STEPWISE: node n's oldest mirrored write to t lands.                   *)
MirrorLand(n, t) ==
    /\ STEPWISE
    /\ alive[n] /\ mq[n][t] /= <<>>
    /\ IF alive[t]
         THEN /\ store' = [store EXCEPT ![t] = Head(mq[n][t])]
              /\ revived' = [revived EXCEPT ![t] = FALSE]
              /\ marked' = [marked EXCEPT ![t] = FALSE]
              /\ leftover' = [leftover EXCEPT ![t] = @ \/ marked[t]]
         ELSE UNCHANGED <<store, revived, marked, leftover>>
    /\ mq' = [mq EXCEPT ![n][t] = Tail(@)]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, fresh, broke, heard,
                   keep, members, evicted, alive, contact, status, view, fwd,
                   unsent, pass, mirror, joiner, ring, xfer, cview, ops,
                   legs, sent, cur, final, swallowed, orphaned, changes,
                   untimed, overlapped, sweep, mrecv, stayed>>

(* STEPWISE: the run of node n's pass opens the mirror window to the     *)
(* owners it promoted and starts sending.                                 *)
OpenPass(n) ==
    /\ STEPWISE
    /\ alive[n] /\ due[n] /= {}
    /\ LET promoted == UNION {d.to : d \in due[n]} IN
         /\ pass' = [pass EXCEPT ![n] = @ \cup promoted]
         /\ mirror' = [mirror EXCEPT ![n] = @ \cup promoted]
    /\ due' = [due EXCEPT ![n] = {}]
    /\ UNCHANGED <<parked, fresh, cancel, listed, waking, broke, heard, keep,
                   members, evicted, alive, contact, status, view, store,
                   marked, fwd, unsent, joiner, ring, xfer, cview, ops, legs,
                   sent, cur, final, swallowed, orphaned, leftover, revived,
                   changes, untimed, overlapped, sweep, mrecv, mq, stayed>>

(* STEPWISE: the roster fetch of node n's pass for the change that        *)
(* started from before fails, and the pass does not run                   *)
(* (park_rereplication_baseline).                                         *)
Park(n, before) ==
    /\ STEPWISE
    /\ alive[n]
    /\ due' = [due EXCEPT ![n] = {d \in @ : d.ring /= before}]
    /\ parked' = [parked EXCEPT ![n] = @ \cup {before}]
    /\ UNCHANGED <<fresh, cancel, listed, waking, broke, heard, keep,
                   members, evicted, alive, contact, status, view, store,
                   marked, fwd, unsent, pass, mirror, joiner, ring, xfer,
                   cview, ops, legs, sent, cur, final, swallowed, orphaned,
                   leftover, revived, changes, untimed, overlapped, sweep,
                   mrecv, mq, stayed>>

(* STEPWISE: node n fetches the roster, with the token of every node      *)
(* discovery has registered, a joiner waiting for its join included, for  *)
(* a pass or a rerun (fetch_rereplication_roster).                        *)
Fetch(n) ==
    /\ STEPWISE
    /\ alive[n]
    /\ fresh' = [fresh EXCEPT ![n] =
                   members \cup {m \in Nodes :
                                   status[m] \in {"out", "joining"}}]
    /\ UNCHANGED <<cancel, listed, waking, due, parked, broke, heard, keep,
                   members, evicted, alive, contact, status, view, store,
                   marked, fwd, unsent, pass, mirror, joiner, ring, xfer,
                   cview, ops, legs, sent, cur, final, swallowed, orphaned,
                   leftover, revived, changes, untimed, overlapped, sweep,
                   mrecv, mq, stayed>>

(* STEPWISE: a run starts on node n for a change from the members before  *)
(* to the members after, and takes over the changes parked on the node    *)
(* (run_superseding_rereplication). An owner that was not on the roster   *)
(* the run fetched gets no copy, and one that started over after the      *)
(* fetch refuses it; either leaves the changes parked. The rerun of       *)
(* parked changes (rerun_stopped_rereplication) starts from the newest of *)
(* them, and its mirror window is that change's.                          *)
TakeOver(n, before, after) ==
    /\ STEPWISE
    /\ alive[n]
    /\ pass' = [pass EXCEPT ![n] = @ \cup (Owed(n, after) \cap fresh[n])]
    /\ mirror' = IF before \in parked[n]
                   THEN [mirror EXCEPT ![n] =
                           @ \cup (Heals(n, before, after) \cap fresh[n])]
                   ELSE mirror
    /\ parked' = IF Owed(n, after) \subseteq fresh[n]
                   THEN [parked EXCEPT ![n] = {}] ELSE parked
    /\ UNCHANGED <<fresh, cancel, listed, waking, due, broke, heard, keep,
                   members, evicted, alive, contact, status, view, store,
                   marked, fwd, unsent, joiner, ring, xfer, cview, ops, legs,
                   sent, cur, final, swallowed, orphaned, leftover, revived,
                   changes, untimed, overlapped, sweep, mrecv, mq, stayed>>

(* STEPWISE: the first heartbeat after a silence reaches discovery.      *)
Wake(n) ==
    /\ STEPWISE
    /\ alive[n] /\ waking[n]
    /\ contact' = [contact EXCEPT ![n] = TRUE]
    /\ waking' = [waking EXCEPT ![n] = FALSE]
    /\ heard' = [x \in Nodes |->
                   IF REREGISTER /\ n \in stayed[x]
                     THEN heard[x] \cup {n} ELSE heard[x]]
    /\ UNCHANGED <<cancel, listed, due, parked, fresh, broke, keep,
                   members, evicted, alive, status, view, store, marked, fwd,
                   unsent, pass, mirror, joiner, ring, xfer, cview, ops,
                   legs, sent, cur, final, swallowed, orphaned, leftover,
                   revived, changes, untimed, overlapped, sweep, mrecv, mq,
                   stayed>>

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
                        \/ StartOver(n) \/ Reregister(n) \/ Sweep(n)
                        \/ GetM(n) \/ CancelLands(n)
                        \/ FlipView(n) \/ DropAttempt(n) \/ Reclaim(n)
                        \/ CloseCutOff(n)
                        \/ OpenPass(n) \/ Wake(n)
                        \/ GetList(n, members)
    \/ \E n \in Nodes : \E d \in due[n] : Park(n, d.ring)
    \/ \E n \in Nodes : \E before \in parked[n] :
         Fetch(n) \/ TakeOver(n, before, view[n])
    \/ \E n, t \in Nodes : PassSend(n, t) \/ MirrorLand(n, t)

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
