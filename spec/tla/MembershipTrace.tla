-------------------------- MODULE MembershipTrace --------------------------
(***************************************************************************)
(* Checks a trace the simulation (src/sim/trace.rs) recorded for one key  *)
(* against Membership.tla: TLC looks for a behaviour of the model that    *)
(* explains every event in the order the trace has them.                  *)
(*                                                                        *)
(* Each record of Trace names its event in the field ev:                  *)
(*                                                                        *)
(*   write    the client starts a write (kind, val) to the nodes in to:   *)
(*            StartOp, after a Refresh if the model's list is older.      *)
(*   reply    node answered a leg (ok: TRUE for S, FALSE for W).          *)
(*   copy     node's copy of the key changed to val (Absent when gone)    *)
(*            with the dead-copy mark marked.                             *)
(*   routed   node served a write and forwarded it to forwards and        *)
(*            mirrored it to mirrors: they must be fwd (or refused) and   *)
(*            Mirrors. The model closes a window in a step the trace does *)
(*            not name, so a window missing here is explained by an early *)
(*            close; one the model has closed is not.                     *)
(*   adopted  node adopted members from a heartbeat ack: Adopt, or        *)
(*            nothing when its view is already those members and it has   *)
(*            no join to confirm.                                         *)
(*   got      node got a list with members from discovery, by a heartbeat *)
(*            or by asking, that differs from its last one: GetList.      *)
(*   published discovery published members: Promote, Evict or nothing.    *)
(*   started  discovery started node's join: StartJoin.                   *)
(*   abandoned discovery gave up node's join: Abandon.                    *)
(*   cancelled node acknowledged discovery's cancel of joiner's join: it  *)
(*            has landed (CancelLands).                                   *)
(*   confirmed the promoted joiner's fence had node confirm the join:     *)
(*            Confirm, or nothing for a node that does not forward the    *)
(*            key.                                                        *)
(*   rejoined node starts over as a new node, its cache cleared:          *)
(*            DropAttempt, StartOver, or nothing for a node that has not  *)
(*            joined since it last did.                                   *)
(*   parked   the roster fetch of node's pass for the change that started *)
(*            from members failed, and the pass did not run: Park.        *)
(*   fetched  node fetched the roster for a pass or a rerun: Fetch.        *)
(*   opened   a run started on node for a change from before to after,    *)
(*            taking over the changes parked there: TakeOver.             *)
(*   kill, silence, heard  the harness ended node's process, held its     *)
(*            heartbeats, or let them through again: Kill, Silence,       *)
(*            Resume.                                                     *)
(*   end      the trace is over: every change the model made to a copy    *)
(*            was observed, and the model has played out too (PlayedOut), *)
(*            so a pass the model owes a new owner and the code never     *)
(*            sent leaves the trace unexplained, a parked one included.   *)
(*                                                                        *)
(* Between events the model may take the steps the trace does not name    *)
(* (a leg applied, a transfer or re-replication send, a refresh, a        *)
(* window closing). Every change such a step, or a named one, makes to a  *)
(* node's copy is owed to that node, in order, and a copy event must pay  *)
(* the oldest change owed to its node. A node's copies change in the      *)
(* order the node made them, but a write forwarded or mirrored to another *)
(* node lands there after the writing node's own copy, while the model    *)
(* writes both in one step.                                               *)
(*                                                                        *)
(* So the changes owed to a node must be the ones its next copy events    *)
(* name, in that order. A step that owes any other is not taken           *)
(* (Payable): no later event could pay it. Without this TLC carries such  *)
(* behaviours to the end of the trace and may not finish.                 *)
(*                                                                        *)
(* A delete forwarded or mirrored to a node leaves a tombstone there that *)
(* refuses a pass's copy for two minutes (accepted in                     *)
(* docs/architecture.html). Membership.tla has no tombstones, so tomb     *)
(* tracks them here, without the expiry: a pass's copy to such a node may *)
(* land or be refused (RefusedPass).                                      *)
(*                                                                        *)
(* A source discovery did not cancel goes on naming the joiner in routed  *)
(* after the joiner has dropped the attempt, though the joiner refuses    *)
(* the forward. DropAttempt ends that forward, so refused keeps its       *)
(* target here.                                                           *)
(*                                                                        *)
(* The configuration declares INVARIANT Unfinished: TLC reports it        *)
(* violated when a behaviour explains the whole trace (accepted), and     *)
(* finds no error when none does (the code diverged from the model).      *)
(***************************************************************************)
EXTENDS Membership, TLC

CONSTANT Trace

VARIABLES pos, owed, tomb, copies, refused

traceVars == <<vars, pos, owed, tomb, copies, refused>>

Changed(n) == store'[n] /= store[n] \/ marked'[n] /= marked[n]

Owe ==
    owed' = [m \in Nodes |->
               IF Changed(m)
                 THEN Append(owed[m], [val |-> store'[m], marked |-> marked'[m]])
                 ELSE owed[m]]

Unnamed ==
    \/ \E n \in Nodes : ApplyLeg(n) \/ CloseForward(n) \/ CloseMirror(n)
    \/ \E s \in Nodes : Transfer(s) \/ Sweep(s) \/ GetM(s)
                       \/ FlipView(s) \/ Reclaim(s) \/ CloseCutOff(s)
                       \/ OpenPass(s) \/ Wake(s) \/ CancelLands(s)
    \/ \E s, t \in Nodes : MirrorLand(s, t)
    \/ Refresh

Check == UNCHANGED <<vars, owed>>

Furthest ==
    pos <= TLCGet(1) \/ (TLCSet(1, pos) /\ PrintT(<<"explained up to", pos - 1>>))

TraceInit ==
    /\ Init
    /\ pos = 1
    /\ owed = [n \in Nodes |-> <<>>]
    /\ tomb = [n \in Nodes |-> FALSE]
    /\ copies = [n \in Nodes |-> 0]
    /\ refused = [n \in Nodes |-> None]
    /\ TLCSet(1, 1)

Silent ==
    /\ pos <= Len(Trace)
    /\ Unnamed
    /\ Owe
    /\ UNCHANGED pos

(* A pass's copy that lands on a dead copy the join in flight took is two *)
(* changes in the code, released and marked again, and owes both.        *)
Retaken(n, t) == STEPWISE /\ PassLands(n, t) /\ marked[t] /\ JoinTook(t)

SilentPass ==
    /\ pos <= Len(Trace)
    /\ \E n, t \in Nodes :
         /\ PassSend(n, t)
         /\ IF Retaken(n, t)
              THEN owed' = [owed EXCEPT ![t] =
                              @ \o <<[val |-> store'[t], marked |-> FALSE],
                                     [val |-> store'[t], marked |-> TRUE]>>]
              ELSE Owe
    /\ UNCHANGED pos

RefusedPass ==
    /\ pos <= Len(Trace)
    /\ \E n, t \in Nodes :
         /\ t \in pass[n] /\ alive[n] /\ n \in members
         /\ PassLands(n, t) /\ tomb[t]
         /\ pass' = [pass EXCEPT ![n] = @ \ {t}]
    /\ UNCHANGED <<pos, owed, cancel, listed, waking, due, parked, fresh,
                   broke, heard, keep, sweep, mrecv, mq, stayed, members,
                   evicted, alive, contact, status, view, store, marked, fwd,
                   unsent, mirror, joiner, ring, xfer, cview, ops, legs,
                   sent, cur, final, swallowed, orphaned, leftover, revived,
                   changes, untimed, overlapped>>

DeleteRelayedTo(m) ==
    \/ \E n \in legs \ legs' :
         /\ cur.kind = "del" /\ fwd[n] /= None /\ ~unsent'[n]
         /\ m \in {fwd[n]} \cup Mirrors(fwd[n])
    \/ \E n \in Nodes :
         /\ mq[n][m] /= <<>> /\ Head(mq[n][m]) = Absent
         /\ MirrorLand(n, m)

Tombstones ==
    tomb' = [m \in Nodes |->
               status'[m] /= "out" /\ (tomb[m] \/ DeleteRelayedTo(m))]

Refusals ==
    refused' = [s \in Nodes |->
                  IF fwd'[s] /= None THEN None
                  ELSE IF fwd[s] /= None /\ status[fwd[s]] = "abandoned"
                          /\ status'[fwd[s]] = "out"
                    THEN fwd[s]
                    ELSE refused[s]]

PlayedOut ==
    /\ legs = {} /\ joiner = None /\ mrecv = {}
    /\ \A n \in members :
         /\ alive[n] /\ contact[n] /\ view[n] = members
         /\ pass[n] = {} /\ due[n] = {} /\ ~sweep[n]
         /\ \A t \in Owed(n, members) : ~PassLands(n, t)
         /\ \A t \in Nodes : mq[n][t] = <<>>
         /\ cancel[n] = None /\ Delivered(n)

Explain(e) ==
    CASE e.ev = "write" ->
           /\ \E k \in Kinds : StartOp(k)
           /\ cur'.kind = e.kind /\ cur'.val = e.val
           /\ legs' = e.to
           /\ UNCHANGED owed
      [] e.ev = "reply" ->
           /\ e.node \notin legs
           /\ e.ok \/ cview = members
           /\ Check
      [] e.ev = "copy" ->
           /\ owed[e.node] /= <<>>
           /\ Head(owed[e.node]) = [val |-> e.val, marked |-> e.marked]
           /\ owed' = [owed EXCEPT ![e.node] = Tail(@)]
           /\ UNCHANGED vars
      [] e.ev = "routed" ->
           /\ \/ {fwd[e.node]} \ {None} = e.forwards
              \/ fwd[e.node] = None /\ {refused[e.node]} = e.forwards
           /\ Mirrors(e.node) = e.mirrors
           /\ Check
      [] e.ev = "adopted" ->
           \/ /\ Adopt(e.node)
              /\ members = e.members
              /\ Owe
           \/ /\ view[e.node] = e.members
              /\ fwd[e.node] \notin members
              /\ Check
      [] e.ev = "got" -> GetList(e.node, e.members) /\ Owe
      [] e.ev = "published" ->
           \/ /\ members = e.members
              /\ Check
           \/ /\ Promote
              /\ members' = e.members
              /\ Owe
           \/ /\ \E n \in Nodes : Evict(n)
              /\ members' = e.members
              /\ Owe
           \/ /\ \E n \in Nodes : Reregister(n)
              /\ members' = e.members
              /\ Owe
      [] e.ev = "started" ->
           /\ StartJoin(e.node)
           /\ Owe
      [] e.ev = "abandoned" ->
           \/ /\ joiner = e.node
              /\ Abandon
              /\ Owe
           \/ /\ joiner = None
              /\ status[e.node] = "abandoned"
              /\ Check
      [] e.ev = "cancelled" ->
           /\ cancel[e.node] /= e.joiner
           /\ Check
      [] e.ev = "confirmed" ->
           \/ Confirm(e.node) /\ Owe
           \/ fwd[e.node] = None /\ Check
      [] e.ev = "rejoined" ->
           \/ /\ status[e.node] = "out"
              /\ Check
           \/ /\ DropAttempt(e.node)
              /\ Owe
           \/ /\ StartOver(e.node)
              /\ Owe
      [] e.ev = "parked" -> Park(e.node, e.members) /\ Owe
      [] e.ev = "fetched" -> Fetch(e.node) /\ Owe
      [] e.ev = "opened" -> TakeOver(e.node, e.before, e.after) /\ Owe
      [] e.ev = "kill" -> Kill(e.node) /\ Owe
      [] e.ev = "silence" -> Silence(e.node) /\ Owe
      [] e.ev = "heard" -> Resume(e.node) /\ Owe
      [] e.ev = "end" ->
           /\ \A n \in Nodes : owed[n] = <<>>
           /\ PlayedOut
           /\ Check

Named ==
    /\ pos <= Len(Trace)
    /\ Explain(Trace[pos])
    /\ pos' = pos + 1

(* One sweep of discovery can evict several members and publish once: the *)
(* evictions before the last one are taken ahead of the published event.  *)
EvictAhead ==
    /\ pos <= Len(Trace)
    /\ Trace[pos].ev = "published"
    /\ \E n \in Nodes : n \notin Trace[pos].members /\ Evict(n)
    /\ Trace[pos].members \subseteq members'
    /\ Trace[pos].members /= members'
    /\ Owe
    /\ UNCHANGED pos

CopiesOn == TLCEval([n \in Nodes |->
    SelectSeq(Trace, LAMBDA e : e.ev = "copy" /\ e.node = n)])

Counted ==
    copies' = IF pos' > pos /\ Trace[pos].ev = "copy"
              THEN [copies EXCEPT ![Trace[pos].node] = @ + 1]
              ELSE copies

Payable(n) ==
    /\ copies'[n] + Len(owed'[n]) <= Len(CopiesOn[n])
    /\ \A i \in 1..Len(owed'[n]) :
         LET e == CopiesOn[n][copies'[n] + i] IN
         owed'[n][i] = [val |-> e.val, marked |-> e.marked]

TraceNext ==
    /\ Silent \/ SilentPass \/ RefusedPass \/ Named \/ EvictAhead
    /\ Tombstones
    /\ Refusals
    /\ Counted
    /\ \A n \in Nodes : Len(owed'[n]) > Len(owed[n]) => Payable(n)

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

Unfinished == pos <= Len(Trace)

=============================================================================
