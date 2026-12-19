module

public import Mathlib.Data.List.Basic

@[expose] public section

namespace Nanocached.ProxyOrder

inductive Kind where
  | none | set | get | incr | del | touch | expire
  deriving DecidableEq, Repr

inductive St where
  | none | deferred | sent | primary | rerun | done
  deriving DecidableEq, Repr

inductive Gate where
  | none | open | done
  deriving DecidableEq, Repr

inductive Node where
  | P | R | A
  deriving DecidableEq, Repr

inductive View where
  | old | new
  deriving DecidableEq, Repr

inductive Disp where
  | none | P | R
  deriving DecidableEq, Repr

inductive Closed where
  | open | closed | cut
  deriving DecidableEq, Repr

structure Frame where
  req : Nat
  write : Bool
  primary : Bool
  retry : Bool
  deriving DecidableEq, Repr

def Kind.isWrite : Kind → Bool
  | .set | .incr | .del | .expire => true
  | _ => false

def Kind.afterPrimary : Kind → Bool
  | .incr | .del | .expire => true
  | _ => false

def update {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β :=
  fun x => if x = a then b else f x

structure State where
  kind : Nat → Kind
  next : Nat
  latest : Nat
  inline : Nat → Bool
  released : Nat → Bool
  st : Nat → St
  waits : Nat → Option Nat
  after : Nat → Option Nat
  dview : Nat → View
  legs : Nat → Node → Bool
  queue : Node → List Frame
  ver : Node → Nat
  vretry : Node → Bool
  gate : Nat → Gate
  sup : Nat → Bool
  refused : Nat → Bool
  replied : Nat → Bool
  displaced : Disp
  view : View
  draining : Bool
  closed : Closed
  overtaken : Bool
  late : Bool

def init : State where
  kind := fun _ => .none
  next := 1
  latest := 0
  inline := fun _ => false
  released := fun _ => true
  st := fun _ => .none
  waits := fun _ => none
  after := fun _ => none
  dview := fun _ => .old
  legs := fun _ _ => false
  queue := fun _ => []
  ver := fun _ => 0
  vretry := fun _ => false
  gate := fun _ => .none
  sup := fun _ => false
  refused := fun _ => false
  replied := fun _ => false
  displaced := .none
  view := .old
  draining := false
  closed := .open
  overtaken := false
  late := false

def owners (v : View) (d : Disp) : Node × Node :=
  match v, d with
  | .old, _ => (.P, .R)
  | .new, .none => (.P, .R)
  | .new, .P => (.A, .R)
  | .new, .R => (.P, .A)

def ownerSet (v : View) (d : Disp) : Node → Bool :=
  fun n => n = (owners v d).1 || n = (owners v d).2

def Disp.node : Disp → Option Node
  | .none => Option.none
  | .P => some .P
  | .R => some .R

def enqueue (q : Node → List Frame) (nodes : Node → Bool) (r : Nat) (k : Kind)
    (primary : Option Node) (retry : Bool) : Node → List Frame :=
  fun n => if nodes n then q n ++ [⟨r, k.isWrite, primary = some n, retry⟩] else q n

def firstLegs (s : State) (k : Kind) : Node → Bool :=
  if k = .get || k.afterPrimary then fun n => n = (owners s.view s.displaced).1
  else ownerSet s.view s.displaced

def pending (s : State) : Option Nat :=
  if s.latest ≠ 0 && !s.released s.latest then some s.latest else none

def waitsReleased (s : State) (w : Option Nat) : Bool :=
  match w with
  | none => true
  | some q => s.released q

def read (s : State) (k : Kind) : State :=
  let r := s.next
  let pend := pending s
  let inl := k = .incr && waitsInline
  let registers := pend.isSome || k.afterPrimary
  let defer := pend.isSome && !inl
  { s with
    kind := update s.kind r k
    next := r + 1
    latest := if registers then r else s.latest
    inline := update s.inline r inl
    released := update s.released r (!registers || (!defer && !k.afterPrimary))
    st := update s.st r (if defer then .deferred else .sent)
    waits := update s.waits r (if defer then pend else none)
    after := update s.after r (if inl then pend else none)
    dview := update s.dview r s.view
    legs := update s.legs r (if defer then fun _ => false else firstLegs s k)
    queue := if defer then s.queue
      else enqueue s.queue (firstLegs s k) r k (some (owners s.view s.displaced).1) false
    gate := update s.gate r (if k.afterPrimary then .open else .none)
    sup := if k.isWrite then fun g => s.sup g || s.gate g = .open else s.sup }
where
  waitsInline : Bool := match pending s with
    | none => true
    | some q => s.inline q

def resultLegs (s : State) (r : Nat) : Node → Bool :=
  if s.kind r = .incr then fun n => n = (owners (s.dview r) s.displaced).2
  else fun n => ownerSet s.view s.displaced n && n ≠ (owners (s.dview r) s.displaced).1

def answered (s : State) (r : Nat) : Bool :=
  s.kind r ≠ .none && (List.all [.P, .R, .A] fun n => !s.legs r n) &&
    (if (s.kind r).afterPrimary then s.st r = .done else s.st r = .sent)

def taken (s : State) : List Nat := (List.range s.next).filter (· ≠ 0)

inductive Action where
  | read (k : Kind)
  | dispatch (r : Nat)
  | apply (n : Node)
  | result (r : Nat)
  | rerun (r : Nat)
  | followUp (r : Nat)
  | displace (n : Disp)
  | refresh
  | reply (r : Nat)
  | drain
  | close
  | cut
  deriving DecidableEq, Repr

def removeLeg (legs : Nat → Node → Bool) (r : Nat) (n : Node) : Nat → Node → Bool :=
  update legs r (fun m => legs r m && m ≠ n)

def addLegs (legs : Nat → Node → Bool) (r : Nat) (more : Node → Bool) : Nat → Node → Bool :=
  update legs r (fun m => legs r m || more m)

def apply (s : State) (n : Node) (f : Frame) (rest : List Frame) : State :=
  let r := f.req
  let popped := update s.queue n rest
  let displacedHere := s.displaced.node = some n
  let s1 : State :=
    if displacedHere then
      let again : Node → Bool :=
        if s.kind r = .get then fun m => m = (owners .new s.displaced).1
        else ownerSet .new s.displaced
      if f.primary && !f.retry && (s.kind r).afterPrimary then
        { s with queue := popped, legs := removeLeg s.legs r n, st := update s.st r .rerun }
      else if f.primary && !f.retry then
        { s with view := .new,
                 queue := enqueue popped again r (s.kind r) (some (owners .new s.displaced).1) true,
                 legs := addLegs (removeLeg s.legs r n) r again,
                 released := update s.released r true }
      else
        { s with queue := popped, legs := removeLeg s.legs r n,
                 refused := if f.write && !f.retry then update s.refused r true else s.refused }
    else
      { s with queue := popped, legs := removeLeg s.legs r n,
               st := if f.primary && !f.retry && (s.kind r).afterPrimary && s.st r = .sent
                 then update s.st r .primary else s.st }
  if f.write && !displacedHere then
    { s1 with ver := update s.ver n f.req, vretry := update s.vretry n f.retry,
              overtaken := s.overtaken || decide (s.ver n > f.req),
              late := s.late || (decide (s.ver n > f.req) && (f.retry || s.vretry n)) }
  else s1

def step (displaceable : Disp → Bool) (drainable : Bool) (s : State) : Action → Option State
  | .read k => if k ≠ .none && !s.draining then some (read s k) else none
  | .dispatch r =>
    if s.st r = .deferred && waitsReleased s (s.waits r) then
      some { s with
        st := update s.st r .sent
        dview := update s.dview r s.view
        legs := update s.legs r (firstLegs s (s.kind r))
        queue := enqueue s.queue (firstLegs s (s.kind r)) r (s.kind r)
          (some (owners s.view s.displaced).1) false
        released := update s.released r (s.released r || !(s.kind r).afterPrimary) }
    else none
  | .apply n =>
    match s.queue n with
    | [] => none
    | f :: rest => some (apply s n f rest)
  | .result r =>
    if s.st r = .primary && waitsReleased s (s.after r) then
      some { s with
        st := update s.st r .done
        legs := addLegs s.legs r (resultLegs s r)
        queue := enqueue s.queue (resultLegs s r) r (s.kind r) none false
        released := update s.released r true }
    else none
  | .rerun r =>
    if s.st r = .rerun && waitsReleased s (s.after r) then
      some { s with
        view := .new
        queue := enqueue s.queue (ownerSet .new s.displaced) r (s.kind r)
          (some (owners .new s.displaced).1) true
        legs := addLegs s.legs r (ownerSet .new s.displaced)
        st := update s.st r .done
        released := update s.released r true }
    else none
  | .followUp r =>
    if s.refused r then
      let s1 := { s with refused := update s.refused r false, view := .new }
      if s.gate r ≠ .none then
        some { s1 with
          gate := update s.gate r .done
          queue := if s.sup r then s.queue
            else update s.queue .A (s.queue .A ++ [⟨r, true, false, false⟩]) }
      else
        some { s1 with queue := update s.queue .A (s.queue .A ++ [⟨r, true, false, true⟩]) }
    else none
  | .displace d =>
    if d ≠ .none && displaceable d && s.displaced = .none then some { s with displaced := d }
    else none
  | .refresh =>
    if s.displaced ≠ .none && s.view = .old then some { s with view := .new } else none
  | .reply r =>
    if !s.replied r && answered s r && ((List.range r).all fun q => q = 0 || s.replied q) then
      some { s with replied := update s.replied r true }
    else none
  | .drain => if drainable && !s.draining then some { s with draining := true } else none
  | .close =>
    if s.draining && s.closed = .open && (taken s).all s.replied then
      some { s with closed := .closed }
    else none
  | .cut => if s.draining && s.closed = .open then some { s with closed := .cut } else none

end Nanocached.ProxyOrder

end
