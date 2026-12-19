module

public import Nanocached.ProxyOrder.Model
import Std.Data.HashSet

open Nanocached.ProxyOrder

def key (bound : Nat) (s : State) : String :=
  let reqs := (List.range bound).map (· + 1)
  let nodes : List Node := [.P, .R, .A]
  let perReq := reqs.map fun r =>
    reprStr (s.kind r, s.inline r, s.released r, s.st r, s.waits r, s.after r, s.dview r,
      nodes.map (s.legs r), s.gate r, s.sup r, s.refused r, s.replied r)
  let perNode := nodes.map fun n => reprStr (s.queue n, s.ver n, s.vretry n)
  reprStr (s.next, s.latest, perReq, perNode, s.displaced, s.view, s.draining, s.closed,
    s.overtaken, s.late)

def actions (bound : Nat) (s : State) : List Action :=
  let reqs := (List.range bound).map (· + 1)
  (if s.next ≤ bound then [Kind.set, .get, .incr, .del, .touch, .expire].map Action.read else []) ++
    reqs.flatMap (fun r => [Action.dispatch r, .result r, .rerun r, .followUp r, .reply r]) ++
    [Action.apply .P, .apply .R, .apply .A, .displace .P, .displace .R, .refresh, .drain, .close,
      .cut]

def explore (bound : Nat) : Nat := Id.run do
  let displaceable : Disp → Bool := fun d => d = .P || d = .R
  let mut seen : Std.HashSet String := Std.HashSet.emptyWithCapacity 1024
  let mut frontier : Array State := #[init]
  seen := seen.insert (key bound init)
  while !frontier.isEmpty do
    let mut next : Array State := #[]
    for s in frontier do
      for a in actions bound s do
        if let some t := step displaceable true s a then
          let k := key bound t
          if !seen.contains k then
            seen := seen.insert k
            next := next.push t
    frontier := next
  return seen.size

public def main (args : List String) : IO Unit := do
  for arg in args do
    IO.println s!"MaxReqs = {arg}: {explore arg.toNat!} distinct states"
