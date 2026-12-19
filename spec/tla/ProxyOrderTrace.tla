------------------------- MODULE ProxyOrderTrace ----------------------------
(***************************************************************************)
(* Checks a trace the proxy's unit tests (src/bin/nanocached-proxy.rs,    *)
(* tests::order_trace) recorded for one client connection and one key     *)
(* against ProxyOrder.tla: TLC looks for a behaviour of the model that    *)
(* explains every event in the order the trace has them. Each request     *)
(* writes its own number as the value (a delete or an expiring touch      *)
(* leaves none, -1), so what a node holds names the request it came from. *)
(*                                                                         *)
(* Each record of Trace names its event in the field ev:                  *)
(*                                                                         *)
(*   read      the reader admitted request req of kind, deferred or not:   *)
(*             Read.                                                       *)
(*   released  request req's order signal was dropped: Dispatch, Result or *)
(*             Rerun of a request that registered.                         *)
(*   applied   node answered the head of its queue and then held holds:    *)
(*             Apply by a node the key has not moved off.                  *)
(*   refused   node answered W: Apply by the node the key moved off.       *)
(*   ring      the proxy published a ring whose owners of the key are      *)
(*             owners: Refresh, or nothing once a step refreshed it.       *)
(*   replied   the connection's writer answered request req: Reply.        *)
(*   draining  the reader stopped for a drain: Drain.                      *)
(*   closed    the drained connection closed: Close.                       *)
(*   end       the test is over: every queue is applied, no follow-up is   *)
(*             left, and every request taken was answered.                 *)
(*                                                                         *)
(* Between events the model may take the steps the trace does not name: a *)
(* deferred dispatch that releases nothing, a follow-up, and the key      *)
(* moving off a node. None of them may release a signal.                  *)
(*                                                                         *)
(* The configuration declares INVARIANT Unfinished: TLC reports it        *)
(* violated when a behaviour explains the whole trace (accepted), and     *)
(* finds no error when none does (the code diverged from the model).      *)
(***************************************************************************)
EXTENDS ProxyOrder, Integers, TLC

CONSTANT Trace

VARIABLES pos, reported

traceVars == <<vars, pos, reported>>

Gone == -1

Val(r) == IF kind[r] \in {"del", "expire"} THEN Gone ELSE r

Holding(n) ==
    IF ver[n] /= 0 THEN Val(ver[n])
    ELSE IF n = "A" THEN Gone ELSE 0

ReleasesOnly(r) ==
    /\ ~released[r] /\ released'[r]
    /\ \A q \in Reqs \ {r} : released'[q] = released[q]

Unnamed ==
    \/ \E r \in Reqs : Dispatch(r) \/ Result(r) \/ Rerun(r) \/ FollowUp(r)
    \/ \E n \in Nodes : Displace(n)

Furthest ==
    pos <= TLCGet(1) \/ (TLCSet(1, pos) /\ PrintT(<<"explained up to", pos - 1>>))

TraceInit ==
    /\ Init
    /\ pos = 1
    /\ reported = {}
    /\ TLCSet(1, 1)

Silent ==
    /\ pos <= Len(Trace)
    /\ Unnamed
    /\ UNCHANGED released
    /\ UNCHANGED <<pos, reported>>

Explain(e) ==
    CASE e.ev = "read" ->
           /\ e.req = next
           /\ Read(e.kind)
           /\ (st'[e.req] = "deferred") = e.deferred
      [] e.ev = "released" ->
           /\ e.req \notin reported
           /\ \/ /\ Dispatch(e.req) \/ Result(e.req) \/ Rerun(e.req)
                 /\ ReleasesOnly(e.req)
              \/ released[e.req] /\ UNCHANGED vars
      [] e.ev = "applied" ->
           /\ e.node /= displaced /\ queue[e.node] /= <<>>
           /\ LET f == Head(queue[e.node]) IN
                e.holds = IF f.write THEN Val(f.req) ELSE Holding(e.node)
           /\ Apply(e.node)
      [] e.ev = "refused" ->
           /\ e.node = displaced
           /\ Apply(e.node)
      [] e.ev = "ring" ->
           \/ /\ e.owners = Owners("old") /\ view = "old"
              /\ UNCHANGED vars
           \/ /\ displaced /= "none" /\ e.owners = Owners("new")
              /\ \/ Refresh
                 \/ view = "new" /\ UNCHANGED vars
      [] e.ev = "replied" -> Reply(e.req)
      [] e.ev = "draining" -> Drain
      [] e.ev = "closed" -> Close
      [] e.ev = "end" ->
           /\ \A n \in Nodes : queue[n] = <<>>
           /\ \A r \in Reqs : ~refused[r]
           /\ \A r \in Taken : replied[r]
           /\ UNCHANGED vars

Named ==
    /\ pos <= Len(Trace)
    /\ Explain(Trace[pos])
    /\ pos' = pos + 1
    /\ reported' = IF Trace[pos].ev = "released"
                      THEN reported \cup {Trace[pos].req} ELSE reported

TraceNext == Silent \/ Named

TraceSpec == TraceInit /\ [][TraceNext]_traceVars

Unfinished == pos <= Len(Trace)

=============================================================================
