------------------------- MODULE CopyLifecycleTrace -------------------------
(***************************************************************************)
(* Checks a trace the simulation (src/sim/trace.rs) recorded for one key  *)
(* while one join or one decommission moves it against CopyLifecycle.tla: *)
(* TLC looks for a behaviour of the model that explains every event in    *)
(* the order the trace has them. The trace holds only the nodes of the    *)
(* model (the key's old owners and T); what other nodes record is left    *)
(* out.                                                                   *)
(*                                                                        *)
(* Each record of Trace names its event in the field ev:                  *)
(*                                                                        *)
(*   write    the client starts an op (kind, val; a clear included) on    *)
(*            the nodes in to:                                            *)
(*            StartOp by the old list or the new one.                     *)
(*   reply    node answered the op's leg.                                 *)
(*   copy     node's copy of the key changed to val (Absent when gone)    *)
(*            with the dead-copy mark marked.                             *)
(*   published discovery published members for cause: Promote, Leave,     *)
(*            Evict, or nothing.                                          *)
(*   closed   source answered T's K: Close.                               *)
(*   lingering the next join's M made source keep T as a lingering        *)
(*            joiner: NextJoin.                                           *)
(*   abandon  the first source began rolling the join back: Abandon.      *)
(*   dropped  the last source's slot of the join was dropped: Dropped.    *)
(*   fence    the join fence on T, or the leave fence on the leaver,      *)
(*            reached state: holding (Promote or Complete), closed,       *)
(*            gave_up (GiveUp), left (Leave), listed.                     *)
(*   end      the trace is over: every change the model made to a copy    *)
(*            was observed, no forward or clear is still queued, and,     *)
(*            unless the scenario stops mid-change (settled is FALSE),    *)
(*            the model has played out too (Quiescent).                   *)
(*                                                                        *)
(* Between events the model may take the steps the trace does not name    *)
(* (a leg applied, a forward delivered, the transfer or the drain, a      *)
(* replayed clear, a confirmation by heartbeat, the sweep, a survivor's   *)
(* re-replication). Every change such a step, or a named one, makes to a  *)
(* node's copy is owed to that node, in order, and a copy event must pay  *)
(* the oldest change owed to its node. A copy the model stores and marks  *)
(* in one step (Arrive) is stored before it is marked in the code, so on  *)
(* a node in Empty a copy event with the value and no mark may come first *)
(* without paying.                                                        *)
(*                                                                        *)
(* The configuration declares INVARIANT Unfinished: TLC reports it        *)
(* violated when a behaviour explains the whole trace (accepted), and     *)
(* finds no error when none does (the code diverged from the model).      *)
(***************************************************************************)
EXTENDS CopyLifecycle, TLC

CONSTANT Trace

VARIABLES pos, owed

traceVars == <<vars, pos, owed>>

Changed(n) ==
    \/ store'[n] /= store[n]
    \/ n \in Sources /\ marked'[n] /= marked[n]

Copy(n) == [val |-> store'[n], marked |-> n \in Sources /\ marked'[n]]

Owe ==
    owed' = [n \in Nodes |->
               IF Changed(n) THEN Append(owed[n], Copy(n)) ELSE owed[n]]

Unnamed ==
    \/ \E n \in Nodes : ApplyLeg(n)
    \/ \E s \in Sources : Take(s) \/ Deliver(s) \/ Peek(s) \/ Send(s) \/ Replay(s)
                          \/ Confirm(s) \/ Ask(s) \/ Sweep(s) \/ PassSend(s)
                          \/ Arrive(s)
    \/ Complete \/ DrainPeek \/ DrainSend \/ DrainStop

Check == UNCHANGED <<vars, owed>>

Furthest ==
    pos <= TLCGet(1) \/ (TLCSet(1, pos) /\ PrintT(<<"explained up to", pos - 1>>))

TraceInit ==
    /\ Init
    /\ pos = 1
    /\ owed = [n \in Nodes |-> <<>>]
    /\ TLCSet(1, 1)

Silent ==
    /\ pos <= Len(Trace)
    /\ Unnamed
    /\ Owe
    /\ UNCHANGED pos

Explain(e) ==
    CASE e.ev = "write" ->
           /\ \E k \in Kinds, r \in {"old", "new"} : StartOp(k, r)
           /\ cur'.kind = e.kind /\ cur'.val = e.val
           /\ legs' = e.to
           /\ UNCHANGED owed
      [] e.ev = "reply" ->
           /\ e.node \notin legs
           /\ Check
      [] e.ev = "copy" ->
           /\ owed[e.node] /= <<>>
           /\ \/ /\ Head(owed[e.node]) = [val |-> e.val, marked |-> e.marked]
                 /\ owed' = [owed EXCEPT ![e.node] = Tail(@)]
              \/ /\ Head(owed[e.node]) = [val |-> e.val, marked |-> TRUE]
                 /\ ~e.marked /\ e.val /= Absent /\ e.node \in Empty
                 /\ UNCHANGED owed
           /\ UNCHANGED vars
      [] e.ev = "published" ->
           \/ /\ T \in e.members
              /\ Promote
              /\ Owe
           \/ /\ e.cause = "left" /\ Leaver \notin e.members
              /\ Leave
              /\ Owe
           \/ /\ e.cause = "evicted" /\ Leaver \notin e.members
              /\ Evict
              /\ Owe
           \/ /\ SCRIPT = "join" => (T \in e.members <=> phase = "published")
              /\ SCRIPT = "leave" /\ Leaver \notin e.members =>
                   phase = "published" \/ evicted
              /\ Check
      [] e.ev = "closed" -> Close(e.node) /\ Owe
      [] e.ev = "abandon" -> Abandon /\ Owe
      [] e.ev = "dropped" -> Dropped /\ Owe
      [] e.ev = "lingering" -> NextJoin(e.node) /\ Owe
      [] e.ev = "fence" ->
           (CASE e.state = "holding" ->
                  \/ SCRIPT = "join" /\ Promote /\ Owe
                  \/ SCRIPT = "leave" /\ Complete /\ Owe
                  \/ fence = "hold" /\ Check
             [] e.state = "closed" ->
                  fence = "open" /\ ~unfenced /\ Check
             [] e.state = "gave_up" ->
                  \/ GiveUp /\ Owe
                  \/ fence = "open" /\ Check
             [] e.state = "left" ->
                  \/ Leave /\ Owe
                  \/ phase = "published" /\ Check
             [] e.state = "listed" -> Check)
      [] e.ev = "end" ->
           /\ \A n \in Nodes : owed[n] = <<>>
           /\ \A s \in Sources : fwd[s] = <<>> /\ pclear[s] = 0
           /\ e.settled => Quiescent
           /\ Check

Named ==
    /\ pos <= Len(Trace)
    /\ Explain(Trace[pos])
    /\ pos' = pos + 1

TraceNext == Silent \/ Named

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

Unfinished == pos <= Len(Trace)

=============================================================================
