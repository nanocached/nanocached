module

public import Nanocached.ProxyOrder.Model

@[expose] public section

namespace Nanocached.ProxyOrder

variable (displaceable : Disp → Bool) (drainable : Bool)

inductive Reachable : State → Prop where
  | init : Reachable init
  | step {s t : State} (a : Action) : Reachable s → step displaceable drainable s a = some t →
      Reachable t

def replicaOf (s : State) (q : Nat) : Node := (owners (s.dview q) s.displaced).2

def NonRetryWrite (f : Frame) : Prop := f.write = true ∧ f.retry = false

def Future (s : State) (q : Nat) (n : Node) : Prop :=
  (s.kind q).isWrite = true ∧
    (s.st q = .deferred ∨
      ((s.st q = .sent ∨ s.st q = .primary) ∧ (s.kind q = .del ∨ s.kind q = .expire)) ∨
      ((s.st q = .sent ∨ s.st q = .primary) ∧ s.kind q = .incr ∧ n = replicaOf s q) ∨
      (s.refused q = true ∧ s.gate q = .open ∧ s.sup q = false ∧ n = .A))

def Pending (s : State) (q : Nat) : Prop := s.st q = .deferred ∨ s.st q = .sent ∨
  s.st q = .primary ∨ s.st q = .rerun

structure Invariant (s : State) : Prop where
  taken : ∀ q, s.kind q ≠ .none ↔ 1 ≤ q ∧ q < s.next
  untaken : ∀ q, ¬(1 ≤ q ∧ q < s.next) → s.released q = true ∧ s.st q = .none ∧
    s.inline q = false ∧ s.gate q = .none ∧ s.refused q = false ∧ s.dview q = .old
  latest : s.latest < s.next
  frames : ∀ n f, f ∈ s.queue n → 1 ≤ f.req ∧ f.req < s.next ∧ f.write = (s.kind f.req).isWrite
  ver : ∀ n, s.ver n ≠ 0 → s.ver n < s.next ∧ (s.kind (s.ver n)).isWrite = true
  viewNew : s.view = .new → s.displaced ≠ .none
  dviewNew : ∀ q, s.dview q = .new → s.view = .new
  downward : ∀ q q2, 1 ≤ q → q < q2 → q2 < s.next → s.released q2 = true → s.released q = true
  chain : ∀ q, s.released q = false →
    s.latest ≠ 0 ∧ q ≤ s.latest ∧ s.released s.latest = false
  inlineChain : ∀ q, s.released q = false → s.inline s.latest = true → s.inline q = true
  inlineKind : ∀ q, s.inline q = true → s.kind q = .incr ∧ s.st q ≠ .deferred ∧ s.st q ≠ .none
  deferredHeld : ∀ q, s.st q = .deferred → s.released q = false
  resultHeld : ∀ q, (s.kind q).afterPrimary = true →
    (s.st q = .sent ∨ s.st q = .primary ∨ s.st q = .rerun) → s.released q = false
  waitsCover : ∀ q2 q, s.st q2 = .deferred → 1 ≤ q → q < q2 →
    s.released q = true ∨ ∃ w, s.waits q2 = some w ∧ q ≤ w
  afterCover : ∀ q2 q, s.inline q2 = true → 1 ≤ q → q < q2 →
    s.released q = true ∨ ∃ w, s.after q2 = some w ∧ q ≤ w
  waitsLt : ∀ q2 w, s.waits q2 = some w → w < q2
  afterLt : ∀ q2 w, s.after q2 = some w → w < q2
  dispatchedAfter : ∀ q2 q, s.st q2 ≠ .deferred → s.st q2 ≠ .none → s.inline q2 = false →
    1 ≤ q → q < q2 → s.released q = true
  framesReleased : ∀ n f, f ∈ s.queue n →
    (f.primary = false ∨ f.retry = true ∨ (s.kind f.req).afterPrimary = false) →
    s.released f.req = true
  refusedReleased : ∀ q, s.refused q = true → s.released q = true
  refusedWrite : ∀ q, s.refused q = true → (s.kind q).isWrite = true
  noRefusalYet : s.displaced = .none → ∀ q, s.refused q = false
  gateOpen : ∀ q, (s.kind q).afterPrimary = true → Pending s q →
    s.gate q = .open ∧ s.refused q = false
  noResultFrameYet : ∀ q n f, f ∈ s.queue n → f.req = q → (s.kind q).afterPrimary = true →
    Pending s q → f.primary = false → f.retry = false → False
  resultFrameOnce : ∀ q n, n ≠ .A → (s.kind q).afterPrimary = true →
    ((s.queue n).filter fun f => f.req = q ∧ f.primary = false ∧ f.retry = false).length ≤ 1
  resultFramePending : ∀ q n f, f ∈ s.queue n → f.req = q → (s.kind q).afterPrimary = true →
    s.displaced.node = some n → f.primary = false → f.retry = false →
    s.gate q = .open ∧ s.refused q = false
  stKind : ∀ q, (s.st q = .primary ∨ s.st q = .rerun) → (s.kind q).afterPrimary = true
  rerunDisplaced : ∀ q, s.st q = .rerun → s.displaced ≠ .none
  gateKind : ∀ q, s.gate q ≠ .none ↔ (s.kind q).afterPrimary = true
  noFollowUpYet : s.displaced = .none → ∀ q, s.gate q ≠ .done
  primaryFrameAt : ∀ n f, f ∈ s.queue n → f.primary = true → f.retry = false →
    (s.kind f.req).afterPrimary = true →
    n = (owners (s.dview f.req) s.displaced).1 ∧ s.st f.req = .sent
  primaryFrameOnce : ∀ q n, (s.kind q).afterPrimary = true →
    ((s.queue n).filter fun f => f.req = q ∧ f.primary = true ∧ f.retry = false).length ≤ 1
  gated : ∀ q, s.refused q = true → s.gate q ≠ .none → s.gate q = .open
  sup : ∀ q q2, s.gate q = .open → q < q2 → q2 < s.next → (s.kind q2).isWrite = true →
    s.sup q = true
  future : ∀ q n, Future s q n →
    (∀ f ∈ s.queue n, NonRetryWrite f → f.req ≤ q) ∧ (s.vretry n = false → s.ver n ≤ q)
  sorted : ∀ n, (s.queue n).Pairwise fun f g => NonRetryWrite f → NonRetryWrite g → f.req ≤ g.req
  held : ∀ n, s.vretry n = false → ∀ f ∈ s.queue n, NonRetryWrite f → s.ver n ≤ f.req
  inOrder : s.overtaken = true → s.late = true

theorem inv_init : Invariant init where
  taken q := by simp [init]; omega
  untaken q _ := by simp [init]
  latest := by simp [init]
  frames n f h := by simp [init] at h
  ver n h := by simp [init] at h
  viewNew h := by simp [init] at h
  dviewNew q h := by simp [init] at h
  downward q q2 _ _ _ _ := by simp [init]
  chain q h := by simp [init] at h
  inlineChain q h := by simp [init] at h
  inlineKind q h := by simp [init] at h
  deferredHeld q h := by simp [init] at h
  resultHeld q _ h := by simp [init] at h
  waitsCover q2 q h := by simp [init] at h
  afterCover q2 q h := by simp [init] at h
  waitsLt q2 w h := by simp [init] at h
  afterLt q2 w h := by simp [init] at h
  dispatchedAfter q2 q _ h := by simp [init] at h
  framesReleased n f h := by simp [init] at h
  refusedReleased q h := by simp [init] at h
  refusedWrite q h := by simp [init] at h
  noRefusalYet _ q := by simp [init]
  gateOpen q _ h := by simp [init, Pending] at h
  noResultFrameYet q n f h := by simp [init] at h
  resultFrameOnce q n _ _ := by simp [init]
  resultFramePending q n f h := by simp [init] at h
  stKind q h := by simp [init] at h
  rerunDisplaced q h := by simp [init] at h
  gateKind q := by simp [init, Kind.afterPrimary]
  noFollowUpYet _ q := by simp [init]
  primaryFrameAt n f h := by simp [init] at h
  primaryFrameOnce q n _ := by simp [init]
  gated q h := by simp [init] at h
  sup q q2 h := by simp [init] at h
  future q n h := by simp [init, Future, Kind.isWrite] at h
  sorted n := by simp [init]
  held n _ f h := by simp [init] at h
  inOrder h := by simp [init] at h

@[simp] theorem update_apply {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) (x : α) :
    update f a b x = if x = a then b else f x := rfl

theorem inv_drain {s : State} (h : Invariant s) : Invariant { s with draining := true } := by
  cases h; constructor <;> assumption

theorem inv_close {s : State} (h : Invariant s) : Invariant { s with closed := .closed } := by
  cases h; constructor <;> assumption

theorem inv_cut {s : State} (h : Invariant s) : Invariant { s with closed := .cut } := by
  cases h; constructor <;> assumption

theorem inv_reply {s : State} (h : Invariant s) (r : Nat) :
    Invariant { s with replied := update s.replied r true } := by
  cases h; constructor <;> assumption

theorem inv_refresh {s : State} (h : Invariant s) (hd : s.displaced ≠ .none) :
    Invariant { s with view := .new } := by
  cases h; constructor <;> first | assumption | exact fun _ => hd | (intro q _; rfl)

theorem dview_old_of_undisplaced {s : State} (h : Invariant s) (hd : s.displaced = .none) (q : Nat) :
    s.dview q = .old := by
  cases hv : s.dview q with
  | old => rfl
  | new => exact absurd hd (h.viewNew (h.dviewNew q hv))

theorem inv_displace {s : State} (h : Invariant s) {d : Disp} (hd : d ≠ .none)
    (hnone : s.displaced = .none) : Invariant { s with displaced := d } := by
  have hown : ∀ q, owners (s.dview q) d = owners (s.dview q) s.displaced := by
    intro q; simp only [dview_old_of_undisplaced h hnone q, owners]
  have hrep : ∀ q, replicaOf { s with displaced := d } q = replicaOf s q := by
    intro q; simp only [replicaOf, hown]
  have hfut : ∀ q n, Future { s with displaced := d } q n → Future s q n := by
    intro q n hf; simpa only [Future, hrep] using hf
  exact { h with
    viewNew := fun _ => hd
    noRefusalYet := fun h' => absurd h' hd
    resultFramePending := fun q n f _ _ hap _ _ _ => by
      refine ⟨?_, h.noRefusalYet hnone q⟩
      have hg := (h.gateKind q).2 hap
      have hnd := h.noFollowUpYet hnone q
      change s.gate q ≠ .none at hg
      cases hgq : s.gate q <;> simp_all
    rerunDisplaced := fun _ _ => hd
    noFollowUpYet := fun h' => absurd h' hd
    primaryFrameAt := fun n f hf hp hr ha => by
      have := h.primaryFrameAt n f hf hp hr ha
      exact ⟨by rw [hown]; exact this.1, this.2⟩
    future := fun q n hf => h.future q n (hfut q n hf) }

theorem mem_enqueue {q : Node → List Frame} {nodes : Node → Bool} {r : Nat} {k : Kind}
    {p : Option Node} {rt : Bool} {n : Node} {f : Frame} :
    f ∈ enqueue q nodes r k p rt n ↔
      f ∈ q n ∨ (nodes n = true ∧ f = ⟨r, k.isWrite, decide (p = some n), rt⟩) := by
  unfold enqueue
  split <;> simp_all

theorem enqueue_pairwise {q : Node → List Frame} {nodes : Node → Bool} {r : Nat} {k : Kind}
    {p : Option Node} {rt : Bool} {n : Node}
    (hsorted : (q n).Pairwise fun f g => NonRetryWrite f → NonRetryWrite g → f.req ≤ g.req)
    (hle : nodes n = true → ∀ f ∈ q n, NonRetryWrite f → k.isWrite = true → rt = false → f.req ≤ r) :
    (enqueue q nodes r k p rt n).Pairwise
      fun f g => NonRetryWrite f → NonRetryWrite g → f.req ≤ g.req := by
  unfold enqueue
  split
  · rw [List.pairwise_append]
    refine ⟨hsorted, by simp, ?_⟩
    intro f hf g hg hnf hng
    simp only [List.mem_singleton] at hg
    subst hg
    rename_i hn
    exact hle hn f hf hnf hng.1 hng.2
  · exact hsorted

theorem filter_enqueue_of_not {q : Node → List Frame} {nodes : Node → Bool} {r : Nat} {k : Kind}
    {p : Option Node} {rt : Bool} {n : Node} (P : Frame → Bool)
    (hnot : nodes n = true → P ⟨r, k.isWrite, decide (p = some n), rt⟩ = false) :
    (enqueue q nodes r k p rt n).filter P = (q n).filter P := by
  unfold enqueue
  split
  · rename_i hn
    rw [List.filter_append]
    simp [hnot hn]
  · rfl

theorem taken_of_st {s : State} (h : Invariant s) {q : Nat} (hst : s.st q ≠ .none) :
    1 ≤ q ∧ q < s.next := by
  by_contra hq
  exact hst (h.untaken q hq).2.1

theorem earlier_released_of_waits {s : State} (h : Invariant s) {r : Nat}
    (hst : s.st r = .deferred) (hw : waitsReleased s (s.waits r) = true) :
    ∀ q, 1 ≤ q → q < r → s.released q = true := by
  intro q hq hqr
  have hr := taken_of_st h (by rw [hst]; simp)
  rcases h.waitsCover r q hst hq hqr with hrel | ⟨w, hwr, hqw⟩
  · exact hrel
  · rw [hwr] at hw
    simp only [waitsReleased] at hw
    rcases Nat.lt_or_eq_of_le hqw with hlt | heq
    · exact h.downward q w hq hlt (by have := h.waitsLt r w hwr; omega) hw
    · rw [heq]; exact hw

theorem future_not_before {s : State} (h : Invariant s) {q r : Nat} {n : Node}
    (hreleased : s.released q = true) (hqr : q < r) (hr : r < s.next)
    (hwrite : (s.kind r).isWrite = true) : ¬ Future s q n := by
  rintro ⟨hqw, hdef | ⟨hsp, hdel⟩ | ⟨hsp, hincr, _⟩ | ⟨_, hopen, hsup, _⟩⟩
  · rw [h.deferredHeld q hdef] at hreleased; cases hreleased
  · have : (s.kind q).afterPrimary = true := by rcases hdel with h' | h' <;> rw [h'] <;> rfl
    rw [h.resultHeld q this (by rcases hsp with h' | h' <;> simp [h'])] at hreleased
    cases hreleased
  · have : (s.kind q).afterPrimary = true := by rw [hincr]; rfl
    rw [h.resultHeld q this (by rcases hsp with h' | h' <;> simp [h'])] at hreleased
    cases hreleased
  · rw [h.sup q r hopen hqr hr hwrite] at hsup; cases hsup

theorem firstLegs_primary_only {s : State} {k : Kind} (hk : k.afterPrimary = true) {n : Node}
    (hn : firstLegs s k n = true) : n = (owners s.view s.displaced).1 := by
  unfold firstLegs at hn
  simp [hk] at hn
  exact hn

def dispatched (s : State) (r : Nat) : State :=
  { s with
    st := update s.st r .sent
    dview := update s.dview r s.view
    legs := update s.legs r (firstLegs s (s.kind r))
    queue := enqueue s.queue (firstLegs s (s.kind r)) r (s.kind r)
      (some (owners s.view s.displaced).1) false
    released := update s.released r (s.released r || !(s.kind r).afterPrimary) }

theorem inv_dispatch {s : State} (h : Invariant s) {r : Nat} (hst : s.st r = .deferred)
    (hw : waitsReleased s (s.waits r) = true) : Invariant (dispatched s r) := by
  have hr := taken_of_st h (by rw [hst]; simp)
  have hearlier := earlier_released_of_waits h hst hw
  have hheld := h.deferredHeld r hst
  have hinl : s.inline r = false := by
    cases hi : s.inline r
    · rfl
    · exact absurd hst (h.inlineKind r hi).2.1
  have hmono : ∀ q, s.released q = true → (dispatched s r).released q = true := by
    intro q hq
    by_cases hqr : q = r
    · subst hqr; rw [hheld] at hq; cases hq
    · simp [dispatched, hqr, hq]
  have hunrel : ∀ q, (dispatched s r).released q = false → s.released q = false := by
    intro q hq; cases hs : s.released q
    · rfl
    · rw [hmono q hs] at hq; cases hq
  have hrelr : (dispatched s r).released r = !(s.kind r).afterPrimary := by
    simp [dispatched, hheld]
  have hrelne : ∀ q, q ≠ r → (dispatched s r).released q = s.released q := by
    intro q hq; simp [dispatched, hq]
  have hpend : ∀ q, Pending (dispatched s r) q ↔ Pending s q := by
    intro q; by_cases hqr : q = r
    · subst hqr; simp [Pending, dispatched, hst]
    · simp [Pending, dispatched, hqr]
  have hqueue : ∀ n f, f ∈ (dispatched s r).queue n ↔ f ∈ s.queue n ∨
      (firstLegs s (s.kind r) n = true ∧
        f = ⟨r, (s.kind r).isWrite, decide (some (owners s.view s.displaced).1 = some n), false⟩) :=
    fun n f => mem_enqueue
  have hfutr : ∀ n, (s.kind r).isWrite = true →
      (∀ f ∈ s.queue n, NonRetryWrite f → f.req ≤ r) ∧ (s.vretry n = false → s.ver n ≤ r) :=
    fun n hwr => h.future r n ⟨hwr, Or.inl hst⟩
  have hnoearlier : ∀ q n, q < r → (s.kind r).isWrite = true → ¬ Future s q n := by
    intro q n hqr hwr
    by_cases hq : 1 ≤ q
    · exact future_not_before h (hearlier q hq hqr) hqr hr.2 hwr
    · rintro ⟨hqw, _⟩
      have : q = 0 := by omega
      subst this
      have := (h.untaken 0 (by omega))
      have hk : s.kind 0 = .none := by
        by_contra hk; have := (h.taken 0).1 hk; omega
      rw [hk] at hqw; cases hqw
  have hfuture_iff : ∀ q n, Future (dispatched s r) q n → q ≠ r → Future s q n := by
    intro q n hf hqr
    simpa [Future, dispatched, replicaOf, hqr] using hf
  have hfirst_primary : ∀ n (f : Frame), (s.kind r).afterPrimary = true →
      firstLegs s (s.kind r) n = true →
      f = ⟨r, (s.kind r).isWrite, decide (some (owners s.view s.displaced).1 = some n), false⟩ →
      f.primary = true := by
    intro n f hap hn hf
    rw [hf, firstLegs_primary_only hap hn]
    simp
  have hreq_taken : ∀ q, s.released q = false → 1 ≤ q := by
    intro q hq
    by_contra hq'
    rw [(h.untaken q (by omega)).1] at hq
    cases hq
  exact {
    taken := h.taken
    untaken := fun q hq => by
      have hne : q ≠ r := by rintro rfl; exact hq hr
      simpa [dispatched, hne] using h.untaken q hq
    latest := h.latest
    frames := fun n f hf => by
      rcases (hqueue n f).1 hf with hold | ⟨_, rfl⟩
      · exact h.frames n f hold
      · exact ⟨hr.1, hr.2, rfl⟩
    ver := h.ver
    viewNew := h.viewNew
    dviewNew := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simpa [dispatched] using hq
      · exact h.dviewNew q (by simpa [dispatched, hqr] using hq)
    downward := fun q q2 hq hqq2 hq2 hrel2 => by
      by_cases hq2r : q2 = r
      · subst hq2r; exact hmono q (hearlier q hq hqq2)
      · rw [hrelne q2 hq2r] at hrel2
        exact hmono q (h.downward q q2 hq hqq2 hq2 hrel2)
    chain := fun q hq => by
      obtain ⟨hl0, hql, hlrel⟩ := h.chain q (hunrel q hq)
      refine ⟨hl0, hql, ?_⟩
      by_cases hlr : s.latest = r
      · show (dispatched s r).released s.latest = false
        rw [hlr, hrelr]
        cases hap : (s.kind r).afterPrimary
        · exfalso
          have hqr : q ≠ r := by
            rintro rfl; rw [hrelr, hap] at hq; cases hq
          have hq1 := hreq_taken q (hunrel q hq)
          rw [hmono q (hearlier q hq1 (by omega))] at hq
          cases hq
        · rfl
      · show (dispatched s r).released s.latest = false
        rw [hrelne _ hlr]; exact hlrel
    inlineChain := fun q hq hl => h.inlineChain q (hunrel q hq) hl
    inlineKind := fun q hq => by
      change s.inline q = true at hq
      have hqr : q ≠ r := by rintro rfl; rw [hinl] at hq; cases hq
      simpa [dispatched, hqr] using h.inlineKind q hq
    deferredHeld := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [dispatched] at hq
      · rw [hrelne q hqr]; exact h.deferredHeld q (by simpa [dispatched, hqr] using hq)
    resultHeld := fun q hap hq => by
      change (s.kind q).afterPrimary = true at hap
      by_cases hqr : q = r
      · subst hqr; rw [hrelr, hap]; rfl
      · rw [hrelne q hqr]; exact h.resultHeld q hap (by simpa [dispatched, hqr] using hq)
    waitsCover := fun q2 q hq2 hq hqq2 => by
      have hq2r : q2 ≠ r := by rintro rfl; simp [dispatched] at hq2
      rcases h.waitsCover q2 q (by simpa [dispatched, hq2r] using hq2) hq hqq2 with h' | h'
      · exact Or.inl (hmono q h')
      · exact Or.inr h'
    afterCover := fun q2 q hq2 hq hqq2 => by
      rcases h.afterCover q2 q hq2 hq hqq2 with h' | h'
      · exact Or.inl (hmono q h')
      · exact Or.inr h'
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := fun q2 q hd hn hi hq hqq2 => by
      by_cases hq2r : q2 = r
      · subst hq2r; exact hmono q (hearlier q hq hqq2)
      · exact hmono q (h.dispatchedAfter q2 q (by simpa [dispatched, hq2r] using hd)
          (by simpa [dispatched, hq2r] using hn) hi hq hqq2)
    framesReleased := fun n f hf hcond => by
      rcases (hqueue n f).1 hf with hold | ⟨hn, hfr⟩
      · exact hmono _ (h.framesReleased n f hold hcond)
      · cases hap : (s.kind r).afterPrimary
        · rw [hfr]; simp [hrelr, hap]
        · exfalso
          have hprim := hfirst_primary n f hap hn hfr
          rcases hcond with hc | hc | hc
          · rw [hprim] at hc; cases hc
          · rw [hfr] at hc; cases hc
          · rw [hfr] at hc; change (s.kind r).afterPrimary = false at hc; rw [hap] at hc; cases hc
    refusedReleased := fun q hq => hmono q (h.refusedReleased q hq)
    refusedWrite := h.refusedWrite
    noRefusalYet := h.noRefusalYet
    gateOpen := fun q hap hp => h.gateOpen q hap ((hpend q).1 hp)
    noResultFrameYet := fun q n f hf hreq hap hp hprim hretry => by
      rcases (hqueue n f).1 hf with hold | ⟨hn, hfr⟩
      · exact h.noResultFrameYet q n f hold hreq hap ((hpend q).1 hp) hprim hretry
      · have hqr : q = r := by rw [← hreq, hfr]
        subst hqr
        rw [hfirst_primary n f hap hn hfr] at hprim
        cases hprim
    resultFrameOnce := fun q n hnA hap => by
      change (s.kind q).afterPrimary = true at hap
      have hold := h.resultFrameOnce q n hnA hap
      show (List.filter _ (enqueue s.queue (firstLegs s (s.kind r)) r (s.kind r)
        (some (owners s.view s.displaced).1) false n)).length ≤ 1
      rw [filter_enqueue_of_not]
      · exact hold
      · intro hn
        simp only [decide_eq_false_iff_not, not_and]
        intro hrq
        subst hrq
        simp
        exact (firstLegs_primary_only hap hn).symm
    resultFramePending := fun q n f hf hreq hap hnA hprim hretry => by
      rcases (hqueue n f).1 hf with hold | ⟨hn, hfr⟩
      · exact h.resultFramePending q n f hold hreq hap hnA hprim hretry
      · have hqr : q = r := by rw [← hreq, hfr]
        subst hqr
        rw [hfirst_primary n f hap hn hfr] at hprim
        cases hprim
    gated := h.gated
    sup := h.sup
    stKind := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [dispatched] at hq
      · exact h.stKind q (by simpa [dispatched, hqr] using hq)
    rerunDisplaced := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [dispatched] at hq
      · exact h.rerunDisplaced q (by simpa [dispatched, hqr] using hq)
    gateKind := h.gateKind
    noFollowUpYet := h.noFollowUpYet
    primaryFrameAt := fun n f hf hp hrt hap => by
      rcases (hqueue n f).1 hf with hold | ⟨hn, hfr⟩
      · have := h.primaryFrameAt n f hold hp hrt hap
        have hne : f.req ≠ r := by intro he; rw [he, hst] at this; exact absurd this.2 (by simp)
        simpa [dispatched, hne] using this
      · rw [hfr] at hap ⊢
        change (s.kind r).afterPrimary = true at hap
        simp [dispatched, firstLegs_primary_only hap hn]
    primaryFrameOnce := fun q n hap => by
      change (s.kind q).afterPrimary = true at hap
      show (List.filter _ (enqueue s.queue (firstLegs s (s.kind r)) r (s.kind r)
        (some (owners s.view s.displaced).1) false n)).length ≤ 1
      by_cases hqr : q = r
      · subst hqr
        have hnone : (s.queue n).filter (fun f => decide (f.req = q ∧ f.primary = true ∧ f.retry = false)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro f hf hc
          simp only [decide_eq_true_eq] at hc
          obtain ⟨hreq, hp, hrt⟩ := hc
          have := (h.primaryFrameAt n f hf hp hrt (by rw [hreq]; exact hap)).2
          rw [hreq, hst] at this; cases this
        unfold enqueue
        split
        · rw [List.filter_append, hnone, List.nil_append]
          exact Nat.le_trans (List.length_filter_le _ _) (by simp)
        · rw [hnone]; simp
      · rw [filter_enqueue_of_not]
        · exact h.primaryFrameOnce q n hap
        · intro _; simp [Ne.symm hqr]
    future := fun q n hf => by
      have hqw : (s.kind q).isWrite = true := hf.1
      by_cases hqr : q = r
      · subst hqr
        obtain ⟨hq1, hq2⟩ := hfutr n hqw
        refine ⟨fun f hf' hnr => ?_, hq2⟩
        rcases (hqueue n f).1 hf' with hold | ⟨_, rfl⟩
        · exact hq1 f hold hnr
        · exact Nat.le_refl _
      · obtain ⟨hq1, hq2⟩ := h.future q n (hfuture_iff q n hf hqr)
        refine ⟨fun f hf' hnr => ?_, hq2⟩
        rcases (hqueue n f).1 hf' with hold | ⟨_, hfr⟩
        · exact hq1 f hold hnr
        · have hrw : (s.kind r).isWrite = true := by rw [hfr] at hnr; exact hnr.1
          rw [hfr]
          show r ≤ q
          by_contra hlt
          exact hnoearlier q n (by omega) hrw (hfuture_iff q n hf hqr)
    sorted := fun n => enqueue_pairwise (h.sorted n)
      (fun _ f hf hnr hwr _ => (hfutr n hwr).1 f hf hnr)
    held := fun n hv f hf hnr => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
      · exact h.held n hv f hold hnr
      · have hrw : (s.kind r).isWrite = true := by rw [hfr] at hnr; exact hnr.1
        rw [hfr]
        exact (hfutr n hrw).2 hv
    inOrder := h.inOrder }

theorem earlier_released_of_after {s : State} (h : Invariant s) {r : Nat}
    (hst : s.st r ≠ .deferred) (hnone : s.st r ≠ .none)
    (hafter : waitsReleased s (s.after r) = true) :
    ∀ q, 1 ≤ q → q < r → s.released q = true := by
  intro q hq hqr
  have hr := taken_of_st h hnone
  cases hi : s.inline r
  · exact h.dispatchedAfter r q hst hnone hi hq hqr
  · rcases h.afterCover r q hi hq hqr with hrel | ⟨w, hwr, hqw⟩
    · exact hrel
    · rw [hwr] at hafter
      simp only [waitsReleased] at hafter
      rcases Nat.lt_or_eq_of_le hqw with hlt | heq
      · exact h.downward q w hq hlt (by have := h.afterLt r w hwr; omega) hafter
      · rw [heq]; exact hafter

theorem filter_length_le_of_sub {l : List Frame} {a : Frame} (P : Frame → Bool) :
    ((a :: l).filter P).length ≤ 1 → P a = true → (l.filter P) = [] := by
  intro hlen ha
  simp only [List.filter_cons, ha, ↓reduceIte, List.length_cons] at hlen
  exact List.eq_nil_of_length_eq_zero (by omega)

theorem kind_write_of_afterPrimary {k : Kind} (h : k.afterPrimary = true) : k.isWrite = true := by
  cases k <;> simp_all [Kind.afterPrimary, Kind.isWrite]

theorem replica_ne_primary {dv v : View} {d : Disp} (hdv : dv = .new → v = .new)
    (hv : v = .new → d ≠ .none) : (owners dv d).2 ≠ (owners v d).1 := by
  cases dv <;> cases v <;> cases d <;> simp_all [owners]

def resulted (s : State) (r : Nat) : State :=
  { s with
    st := update s.st r .done
    legs := addLegs s.legs r (resultLegs s r)
    queue := enqueue s.queue (resultLegs s r) r (s.kind r) none false
    released := update s.released r true }

theorem inv_result {s : State} (h : Invariant s) {r : Nat} (hst : s.st r = .primary)
    (hafter : waitsReleased s (s.after r) = true) : Invariant (resulted s r) := by
  have hap := h.stKind r (Or.inl hst)
  have hr := taken_of_st h (by rw [hst]; simp)
  have hearlier := earlier_released_of_after h (by rw [hst]; simp) (by rw [hst]; simp) hafter
  have hheld := h.resultHeld r hap (by simp [hst])
  have hpendr : Pending s r := by simp [Pending, hst]
  have hgate := h.gateOpen r hap hpendr
  have hwr := kind_write_of_afterPrimary hap
  have hmono : ∀ q, s.released q = true → (resulted s r).released q = true := by
    intro q hq; by_cases hqr : q = r <;> simp [resulted, hqr, hq]
  have hrelne : ∀ q, q ≠ r → (resulted s r).released q = s.released q := by
    intro q hq; simp [resulted, hq]
  have hunrel : ∀ q, (resulted s r).released q = false → q ≠ r ∧ s.released q = false := by
    intro q hq
    by_cases hqr : q = r
    · subst hqr; simp [resulted] at hq
    · exact ⟨hqr, by rw [← hrelne q hqr]; exact hq⟩
  have hstne : ∀ q, q ≠ r → (resulted s r).st q = s.st q := by
    intro q hq; simp [resulted, hq]
  have hqueue : ∀ n f, f ∈ (resulted s r).queue n ↔ f ∈ s.queue n ∨
      (resultLegs s r n = true ∧ f = ⟨r, (s.kind r).isWrite, decide ((none : Option Node) = some n), false⟩) :=
    fun n f => mem_enqueue
  have hnoframe : ∀ n f, f ∈ s.queue n → f.req = r → f.primary = false → f.retry = false → False :=
    fun n f hf hreq hp hrt => h.noResultFrameYet r n f hf hreq hap hpendr hp hrt
  have hfutr : ∀ n, resultLegs s r n = true →
      (∀ f ∈ s.queue n, NonRetryWrite f → f.req ≤ r) ∧ (s.vretry n = false → s.ver n ≤ r) := by
    intro n hn
    apply h.future r n
    refine ⟨hwr, Or.inr ?_⟩
    by_cases hincr : s.kind r = .incr
    · refine Or.inr (Or.inl ⟨Or.inr hst, hincr, ?_⟩)
      unfold resultLegs at hn
      simp [hincr] at hn
      exact hn
    · refine Or.inl ⟨Or.inr hst, ?_⟩
      cases hk : s.kind r <;> simp_all [Kind.afterPrimary]
  have hnotfut : ∀ q n, q < r → ¬ Future s q n := by
    intro q n hqr hf
    by_cases hq : 1 ≤ q
    · exact future_not_before h (hearlier q hq hqr) hqr hr.2 hwr hf
    · have hq0 : q = 0 := by omega
      subst hq0
      have hk : s.kind 0 = .none := by
        by_contra hk; have := (h.taken 0).1 hk; omega
      have := hf.1; rw [hk] at this; cases this
  have hfutne : ∀ q n, q ≠ r → Future (resulted s r) q n → Future s q n := by
    intro q n hqr hf
    simpa [Future, resulted, replicaOf, hqr] using hf
  have hreq_taken : ∀ q, s.released q = false → 1 ≤ q := by
    intro q hq
    by_contra hq'
    rw [(h.untaken q (by omega)).1] at hq
    cases hq
  exact {
    taken := h.taken
    untaken := fun q hq => by
      have hne : q ≠ r := by rintro rfl; exact hq hr
      simpa [resulted, hne] using h.untaken q hq
    latest := h.latest
    frames := fun n f hf => by
      rcases (hqueue n f).1 hf with hold | ⟨_, rfl⟩
      · exact h.frames n f hold
      · exact ⟨hr.1, hr.2, rfl⟩
    ver := h.ver
    viewNew := h.viewNew
    dviewNew := h.dviewNew
    downward := fun q q2 hq hqq2 hq2 hrel2 => by
      by_cases hq2r : q2 = r
      · subst hq2r; exact hmono q (hearlier q hq hqq2)
      · rw [hrelne q2 hq2r] at hrel2
        exact hmono q (h.downward q q2 hq hqq2 hq2 hrel2)
    chain := fun q hq => by
      obtain ⟨hqr, hq'⟩ := hunrel q hq
      obtain ⟨hl0, hql, hlrel⟩ := h.chain q hq'
      refine ⟨hl0, hql, ?_⟩
      show (resulted s r).released s.latest = false
      by_cases hlr : s.latest = r
      · exfalso
        rw [hmono q (hearlier q (hreq_taken q hq') (by omega))] at hq
        cases hq
      · rw [hrelne _ hlr]; exact hlrel
    inlineChain := fun q hq hl => h.inlineChain q (hunrel q hq).2 hl
    inlineKind := fun q hq => by
      have := h.inlineKind q hq
      by_cases hqr : q = r
      · subst hqr; simp [resulted, this.1]
      · simpa [resulted, hqr] using this
    deferredHeld := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [resulted] at hq
      · rw [hrelne q hqr]; exact h.deferredHeld q (by rw [← hstne q hqr]; exact hq)
    resultHeld := fun q hapq hq => by
      by_cases hqr : q = r
      · subst hqr; simp [resulted] at hq
      · rw [hrelne q hqr]; exact h.resultHeld q hapq (by rw [← hstne q hqr]; exact hq)
    waitsCover := fun q2 q hq2 hq hqq2 => by
      have hq2r : q2 ≠ r := by rintro rfl; simp [resulted] at hq2
      rcases h.waitsCover q2 q (by rw [← hstne q2 hq2r]; exact hq2) hq hqq2 with h' | h'
      · exact Or.inl (hmono q h')
      · exact Or.inr h'
    afterCover := fun q2 q hq2 hq hqq2 => by
      rcases h.afterCover q2 q hq2 hq hqq2 with h' | h'
      · exact Or.inl (hmono q h')
      · exact Or.inr h'
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := fun q2 q hd hn hi hq hqq2 => by
      by_cases hq2r : q2 = r
      · subst hq2r; exact hmono q (hearlier q hq hqq2)
      · exact hmono q (h.dispatchedAfter q2 q (by rw [← hstne q2 hq2r]; exact hd)
          (by rw [← hstne q2 hq2r]; exact hn) hi hq hqq2)
    framesReleased := fun n f hf hcond => by
      rcases (hqueue n f).1 hf with hold | ⟨_, rfl⟩
      · exact hmono _ (h.framesReleased n f hold hcond)
      · simp [resulted]
    refusedReleased := fun q hq => hmono q (h.refusedReleased q hq)
    refusedWrite := h.refusedWrite
    noRefusalYet := h.noRefusalYet
    gateOpen := fun q hapq hp => by
      by_cases hqr : q = r
      · subst hqr; simp [Pending, resulted] at hp
      · exact h.gateOpen q hapq (by simpa [Pending, resulted, hqr] using hp)
    noResultFrameYet := fun q n f hf hreq hapq hp hprim hretry => by
      by_cases hqr : q = r
      · subst hqr; simp [Pending, resulted] at hp
      · rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
        · exact h.noResultFrameYet q n f hold hreq hapq
            (by simpa [Pending, resulted, hqr] using hp) hprim hretry
        · rw [hfr] at hreq; exact hqr hreq.symm
    resultFrameOnce := fun q n hnA hapq => by
      show (List.filter _ (enqueue s.queue (resultLegs s r) r (s.kind r) none false n)).length ≤ 1
      by_cases hqr : q = r
      · subst hqr
        have hnone : (s.queue n).filter
            (fun f => decide (f.req = q ∧ f.primary = false ∧ f.retry = false)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro f hf hc
          simp only [decide_eq_true_eq] at hc
          exact hnoframe n f hf hc.1 hc.2.1 hc.2.2
        unfold enqueue
        split
        · rw [List.filter_append, hnone, List.nil_append]
          exact Nat.le_trans (List.length_filter_le _ _) (by simp)
        · rw [hnone]; simp
      · rw [filter_enqueue_of_not]
        · exact h.resultFrameOnce q n hnA hapq
        · intro _; simp [Ne.symm hqr]
    resultFramePending := fun q n f hf hreq hapq hd hprim hretry => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
      · exact h.resultFramePending q n f hold hreq hapq hd hprim hretry
      · rw [hfr] at hreq; subst hreq; exact hgate
    gated := h.gated
    sup := h.sup
    stKind := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [resulted] at hq
      · exact h.stKind q (by rw [← hstne q hqr]; exact hq)
    rerunDisplaced := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [resulted] at hq
      · exact h.rerunDisplaced q (by rw [← hstne q hqr]; exact hq)
    gateKind := h.gateKind
    noFollowUpYet := h.noFollowUpYet
    primaryFrameAt := fun n f hf hp hrt hapf => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
      · have := h.primaryFrameAt n f hold hp hrt hapf
        have hne : f.req ≠ r := by intro he; rw [he, hst] at this; exact absurd this.2 (by simp)
        exact ⟨this.1, by rw [hstne _ hne]; exact this.2⟩
      · rw [hfr] at hp; simp at hp
    primaryFrameOnce := fun q n hapq => by
      show (List.filter _ (enqueue s.queue (resultLegs s r) r (s.kind r) none false n)).length ≤ 1
      rw [filter_enqueue_of_not]
      · exact h.primaryFrameOnce q n hapq
      · intro _; simp
    future := fun q n hf => by
      by_cases hqr : q = r
      · subst hqr
        rcases hf.2 with hd | ⟨hsp, _⟩ | ⟨hsp, _⟩ | ⟨href, _⟩
        · simp [resulted] at hd
        · rcases hsp with h' | h' <;> simp [resulted] at h'
        · rcases hsp with h' | h' <;> simp [resulted] at h'
        · change s.refused q = true at href; rw [hgate.2] at href; cases href
      · obtain ⟨hq1, hq2⟩ := h.future q n (hfutne q n hqr hf)
        refine ⟨fun f hf' hnr => ?_, hq2⟩
        rcases (hqueue n f).1 hf' with hold | ⟨_, hfr⟩
        · exact hq1 f hold hnr
        · rw [hfr]
          show r ≤ q
          by_contra hlt
          exact hnotfut q n (by omega) (hfutne q n hqr hf)
    sorted := fun n => enqueue_pairwise (h.sorted n)
      (fun hn f hf hnr _ _ => (hfutr n hn).1 f hf hnr)
    held := fun n hv f hf hnr => by
      rcases (hqueue n f).1 hf with hold | ⟨hn, hfr⟩
      · exact h.held n hv f hold hnr
      · rw [hfr]; exact (hfutr n hn).2 hv
    inOrder := h.inOrder }

def reran (s : State) (r : Nat) : State :=
  { s with
    view := .new
    queue := enqueue s.queue (ownerSet .new s.displaced) r (s.kind r)
      (some (owners .new s.displaced).1) true
    legs := addLegs s.legs r (ownerSet .new s.displaced)
    st := update s.st r .done
    released := update s.released r true }

theorem inv_rerun {s : State} (h : Invariant s) {r : Nat} (hst : s.st r = .rerun)
    (hafter : waitsReleased s (s.after r) = true) : Invariant (reran s r) := by
  have hap := h.stKind r (Or.inr hst)
  have hd := h.rerunDisplaced r hst
  have hr := taken_of_st h (by rw [hst]; simp)
  have hearlier := earlier_released_of_after h (by rw [hst]; simp) (by rw [hst]; simp) hafter
  have hpendr : Pending s r := by simp [Pending, hst]
  have hgate := h.gateOpen r hap hpendr
  have hmono : ∀ q, s.released q = true → (reran s r).released q = true := by
    intro q hq; by_cases hqr : q = r <;> simp [reran, hqr, hq]
  have hrelne : ∀ q, q ≠ r → (reran s r).released q = s.released q := by
    intro q hq; simp [reran, hq]
  have hunrel : ∀ q, (reran s r).released q = false → q ≠ r ∧ s.released q = false := by
    intro q hq
    by_cases hqr : q = r
    · subst hqr; simp [reran] at hq
    · exact ⟨hqr, by rw [← hrelne q hqr]; exact hq⟩
  have hstne : ∀ q, q ≠ r → (reran s r).st q = s.st q := by
    intro q hq; simp [reran, hq]
  have hqueue : ∀ n f, f ∈ (reran s r).queue n ↔ f ∈ s.queue n ∨
      (ownerSet .new s.displaced n = true ∧
        f = ⟨r, (s.kind r).isWrite, decide (some (owners .new s.displaced).1 = some n), true⟩) :=
    fun n f => mem_enqueue
  have hfutne : ∀ q n, q ≠ r → Future (reran s r) q n → Future s q n := by
    intro q n hqr hf
    simpa [Future, reran, replicaOf, hqr] using hf
  have hreq_taken : ∀ q, s.released q = false → 1 ≤ q := by
    intro q hq
    by_contra hq'
    rw [(h.untaken q (by omega)).1] at hq
    cases hq
  exact {
    taken := h.taken
    untaken := fun q hq => by
      have hne : q ≠ r := by rintro rfl; exact hq hr
      simpa [reran, hne] using h.untaken q hq
    latest := h.latest
    frames := fun n f hf => by
      rcases (hqueue n f).1 hf with hold | ⟨_, rfl⟩
      · exact h.frames n f hold
      · exact ⟨hr.1, hr.2, rfl⟩
    ver := h.ver
    viewNew := fun _ => hd
    dviewNew := fun _ _ => rfl
    downward := fun q q2 hq hqq2 hq2 hrel2 => by
      by_cases hq2r : q2 = r
      · subst hq2r; exact hmono q (hearlier q hq hqq2)
      · rw [hrelne q2 hq2r] at hrel2
        exact hmono q (h.downward q q2 hq hqq2 hq2 hrel2)
    chain := fun q hq => by
      obtain ⟨hqr, hq'⟩ := hunrel q hq
      obtain ⟨hl0, hql, hlrel⟩ := h.chain q hq'
      refine ⟨hl0, hql, ?_⟩
      show (reran s r).released s.latest = false
      by_cases hlr : s.latest = r
      · exfalso
        rw [hmono q (hearlier q (hreq_taken q hq') (by omega))] at hq
        cases hq
      · rw [hrelne _ hlr]; exact hlrel
    inlineChain := fun q hq hl => h.inlineChain q (hunrel q hq).2 hl
    inlineKind := fun q hq => by
      have := h.inlineKind q hq
      by_cases hqr : q = r
      · subst hqr; simp [reran, this.1]
      · simpa [reran, hqr] using this
    deferredHeld := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [reran] at hq
      · rw [hrelne q hqr]; exact h.deferredHeld q (by rw [← hstne q hqr]; exact hq)
    resultHeld := fun q hapq hq => by
      by_cases hqr : q = r
      · subst hqr; simp [reran] at hq
      · rw [hrelne q hqr]; exact h.resultHeld q hapq (by rw [← hstne q hqr]; exact hq)
    waitsCover := fun q2 q hq2 hq hqq2 => by
      have hq2r : q2 ≠ r := by rintro rfl; simp [reran] at hq2
      rcases h.waitsCover q2 q (by rw [← hstne q2 hq2r]; exact hq2) hq hqq2 with h' | h'
      · exact Or.inl (hmono q h')
      · exact Or.inr h'
    afterCover := fun q2 q hq2 hq hqq2 => by
      rcases h.afterCover q2 q hq2 hq hqq2 with h' | h'
      · exact Or.inl (hmono q h')
      · exact Or.inr h'
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := fun q2 q hd' hn hi hq hqq2 => by
      by_cases hq2r : q2 = r
      · subst hq2r; exact hmono q (hearlier q hq hqq2)
      · exact hmono q (h.dispatchedAfter q2 q (by rw [← hstne q2 hq2r]; exact hd')
          (by rw [← hstne q2 hq2r]; exact hn) hi hq hqq2)
    framesReleased := fun n f hf hcond => by
      rcases (hqueue n f).1 hf with hold | ⟨_, rfl⟩
      · exact hmono _ (h.framesReleased n f hold hcond)
      · simp [reran]
    refusedReleased := fun q hq => hmono q (h.refusedReleased q hq)
    refusedWrite := h.refusedWrite
    noRefusalYet := h.noRefusalYet
    gateOpen := fun q hapq hp => by
      by_cases hqr : q = r
      · subst hqr; simp [Pending, reran] at hp
      · exact h.gateOpen q hapq (by simpa [Pending, reran, hqr] using hp)
    noResultFrameYet := fun q n f hf hreq hapq hp hprim hretry => by
      by_cases hqr : q = r
      · subst hqr; simp [Pending, reran] at hp
      · rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
        · exact h.noResultFrameYet q n f hold hreq hapq
            (by simpa [Pending, reran, hqr] using hp) hprim hretry
        · rw [hfr] at hretry; cases hretry
    resultFrameOnce := fun q n hnA hapq => by
      show (List.filter _ (enqueue s.queue (ownerSet .new s.displaced) r (s.kind r)
        (some (owners .new s.displaced).1) true n)).length ≤ 1
      rw [filter_enqueue_of_not]
      · exact h.resultFrameOnce q n hnA hapq
      · intro _; simp
    resultFramePending := fun q n f hf hreq hapq hd' hprim hretry => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
      · exact h.resultFramePending q n f hold hreq hapq hd' hprim hretry
      · rw [hfr] at hretry; cases hretry
    gated := h.gated
    sup := h.sup
    stKind := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; simp [reran] at hq
      · exact h.stKind q (by rw [← hstne q hqr]; exact hq)
    rerunDisplaced := fun _ _ => hd
    gateKind := h.gateKind
    noFollowUpYet := h.noFollowUpYet
    primaryFrameAt := fun n f hf hp hrt hapf => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
      · have := h.primaryFrameAt n f hold hp hrt hapf
        have hne : f.req ≠ r := by intro he; rw [he, hst] at this; exact absurd this.2 (by simp)
        exact ⟨this.1, by rw [hstne _ hne]; exact this.2⟩
      · rw [hfr] at hrt; cases hrt
    primaryFrameOnce := fun q n hapq => by
      show (List.filter _ (enqueue s.queue (ownerSet .new s.displaced) r (s.kind r)
        (some (owners .new s.displaced).1) true n)).length ≤ 1
      rw [filter_enqueue_of_not]
      · exact h.primaryFrameOnce q n hapq
      · intro _; simp
    future := fun q n hf => by
      by_cases hqr : q = r
      · subst hqr
        rcases hf.2 with hd' | ⟨hsp, _⟩ | ⟨hsp, _⟩ | ⟨href, _⟩
        · simp [reran] at hd'
        · rcases hsp with h' | h' <;> simp [reran] at h'
        · rcases hsp with h' | h' <;> simp [reran] at h'
        · change s.refused q = true at href; rw [hgate.2] at href; cases href
      · obtain ⟨hq1, hq2⟩ := h.future q n (hfutne q n hqr hf)
        refine ⟨fun f hf' hnr => ?_, hq2⟩
        rcases (hqueue n f).1 hf' with hold | ⟨_, hfr⟩
        · exact hq1 f hold hnr
        · rw [hfr] at hnr; exact absurd hnr.2 (by simp)
    sorted := fun n => enqueue_pairwise (h.sorted n) (fun _ _ _ _ _ hrt => by cases hrt)
    held := fun n hv f hf hnr => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfr⟩
      · exact h.held n hv f hold hnr
      · rw [hfr] at hnr; exact absurd hnr.2 (by simp)
    inOrder := h.inOrder }

theorem refused_facts {s : State} (h : Invariant s) {r : Nat} (hrf : s.refused r = true) :
    s.displaced ≠ .none ∧ s.released r = true ∧ 1 ≤ r ∧ r < s.next ∧
      ((s.kind r).afterPrimary = true → ¬ Pending s r) ∧ (s.kind r).isWrite = true := by
  have hd : s.displaced ≠ .none := fun hd => by rw [h.noRefusalYet hd r] at hrf; cases hrf
  have hrel := h.refusedReleased r hrf
  have hr : 1 ≤ r ∧ r < s.next := by
    by_contra hr; rw [(h.untaken r hr).2.2.2.2.1] at hrf; cases hrf
  refine ⟨hd, hrel, hr.1, hr.2, ?_, h.refusedWrite r hrf⟩
  intro hap hp
  rcases hp with hp | hp | hp | hp
  · rw [h.deferredHeld r hp] at hrel; cases hrel
  all_goals
    rw [h.resultHeld r hap (by simp [hp])] at hrel
    cases hrel

def followedUp (s : State) (r : Nat) (extra : List Frame) (closes : Bool) : State :=
  { s with
    refused := update s.refused r false
    view := .new
    gate := if closes then update s.gate r .done else s.gate
    queue := update s.queue .A (s.queue .A ++ extra) }

theorem disp_node_ne_A {d : Disp} {n : Node} (h : d.node = some n) : n ≠ .A := by
  cases d <;> simp [Disp.node] at h <;> subst h <;> simp

theorem inv_followUp {s : State} (h : Invariant s) {r : Nat} (hrf : s.refused r = true)
    {extra : List Frame} {closes : Bool} (hcloses : closes = true ↔ s.gate r ≠ .none)
    (hextra : ∀ f ∈ extra, f = ⟨r, true, false, f.retry⟩ ∧
      (f.retry = false → s.gate r ≠ .none ∧ s.sup r = false)) :
    Invariant (followedUp s r extra closes) := by
  obtain ⟨hd, hrel, hr1, hr2, hnotpend, hwr⟩ := refused_facts h hrf
  have hearlier : ∀ q, 1 ≤ q → q < r → s.released q = true :=
    fun q hq hqr => h.downward q r hq hqr hr2 hrel
  have hqueue : ∀ n f, f ∈ (followedUp s r extra closes).queue n ↔
      f ∈ s.queue n ∨ (n = .A ∧ f ∈ extra) := by
    intro n f
    by_cases hn : n = .A
    · subst hn; simp [followedUp]
    · simp [followedUp, hn]
  have hgate_ne : ∀ q, q ≠ r → (followedUp s r extra closes).gate q = s.gate q := by
    intro q hq; cases closes <;> simp [followedUp, hq]
  have hrefused_ne : ∀ q, q ≠ r → (followedUp s r extra closes).refused q = s.refused q := by
    intro q hq; simp [followedUp, hq]
  have hgate_r : (followedUp s r extra closes).gate r ≠ .open := by
    cases hc : closes
    · have : s.gate r = .none := by
        by_contra hg; have := hcloses.2 hg; rw [hc] at this; cases this
      simp [followedUp, this]
    · simp [followedUp]
  have hgated_open : s.gate r ≠ .none → s.gate r = .open := h.gated r hrf
  have hnotfut : ∀ q n, q < r → ¬ Future s q n := by
    intro q n hqr hf
    by_cases hq : 1 ≤ q
    · exact future_not_before h (hearlier q hq hqr) hqr hr2 hwr hf
    · have hq0 : q = 0 := by omega
      subst hq0
      have hk : s.kind 0 = .none := by
        by_contra hk; have := (h.taken 0).1 hk; omega
      have := hf.1; rw [hk] at this; cases this
  have hfutne : ∀ q n, q ≠ r → Future (followedUp s r extra closes) q n → Future s q n := by
    intro q n hqr hf
    have hg := hgate_ne q hqr
    have hrf' := hrefused_ne q hqr
    unfold Future at hf ⊢
    simp only [replicaOf] at hf ⊢
    rw [hg, hrf'] at hf
    exact hf
  have hfutr : ∀ f ∈ extra, NonRetryWrite f →
      (∀ g ∈ s.queue .A, NonRetryWrite g → g.req ≤ r) ∧ (s.vretry .A = false → s.ver .A ≤ r) := by
    intro f hf hnr
    obtain ⟨hfeq, hcond⟩ := hextra f hf
    obtain ⟨hg, hsup⟩ := hcond hnr.2
    exact h.future r .A ⟨hwr, Or.inr (Or.inr (Or.inr ⟨hrf, hgated_open hg, hsup, rfl⟩))⟩
  exact {
    taken := h.taken
    untaken := fun q hq => by
      have hne : q ≠ r := by rintro rfl; exact hq ⟨hr1, hr2⟩
      have := h.untaken q hq
      refine ⟨this.1, this.2.1, this.2.2.1, by rw [hgate_ne q hne]; exact this.2.2.2.1,
        by rw [hrefused_ne q hne]; exact this.2.2.2.2.1, this.2.2.2.2.2⟩
    latest := h.latest
    frames := fun n f hf => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfe⟩
      · exact h.frames n f hold
      · obtain ⟨hfeq, _⟩ := hextra f hfe
        rw [hfeq]; exact ⟨hr1, hr2, hwr.symm⟩
    ver := h.ver
    viewNew := fun _ => hd
    dviewNew := fun _ _ => rfl
    downward := h.downward
    chain := h.chain
    inlineChain := h.inlineChain
    inlineKind := h.inlineKind
    deferredHeld := h.deferredHeld
    resultHeld := h.resultHeld
    waitsCover := h.waitsCover
    afterCover := h.afterCover
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := h.dispatchedAfter
    framesReleased := fun n f hf hcond => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfe⟩
      · exact h.framesReleased n f hold hcond
      · obtain ⟨hfeq, _⟩ := hextra f hfe
        rw [hfeq]; exact hrel
    refusedReleased := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; exact hrel
      · rw [hrefused_ne q hqr] at hq; exact h.refusedReleased q hq
    refusedWrite := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; exact hwr
      · rw [hrefused_ne q hqr] at hq; exact h.refusedWrite q hq
    noRefusalYet := fun h' => absurd h' hd
    gateOpen := fun q hap hp => by
      by_cases hqr : q = r
      · subst hqr; exact absurd hp (hnotpend hap)
      · have := h.gateOpen q hap hp
        exact ⟨by rw [hgate_ne q hqr]; exact this.1, by rw [hrefused_ne q hqr]; exact this.2⟩
    noResultFrameYet := fun q n f hf hreq hap hp hprim hretry => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfe⟩
      · exact h.noResultFrameYet q n f hold hreq hap hp hprim hretry
      · obtain ⟨hfeq, _⟩ := hextra f hfe
        have : q = r := by rw [← hreq, hfeq]
        subst this
        exact hnotpend hap hp
    resultFrameOnce := fun q n hnA hap => by
      show (List.filter _ ((followedUp s r extra closes).queue n)).length ≤ 1
      simp only [followedUp, update_apply, hnA, ↓reduceIte]
      exact h.resultFrameOnce q n hnA hap
    resultFramePending := fun q n f hf hreq hap hdn hprim hretry => by
      have hnA := disp_node_ne_A hdn
      rcases (hqueue n f).1 hf with hold | ⟨hnA', _⟩
      · have := h.resultFramePending q n f hold hreq hap hdn hprim hretry
        by_cases hqr : q = r
        · subst hqr; rw [hrf] at this; exact absurd this.2 (by simp)
        · exact ⟨by rw [hgate_ne q hqr]; exact this.1, by rw [hrefused_ne q hqr]; exact this.2⟩
      · exact absurd hnA' hnA
    gated := fun q hq hg => by
      by_cases hqr : q = r
      · subst hqr; simp [followedUp] at hq
      · rw [hrefused_ne q hqr] at hq; rw [hgate_ne q hqr] at hg ⊢; exact h.gated q hq hg
    sup := fun q q2 hg hqq2 hq2 hw2 => by
      by_cases hqr : q = r
      · subst hqr; exact absurd hg hgate_r
      · rw [hgate_ne q hqr] at hg; exact h.sup q q2 hg hqq2 hq2 hw2
    stKind := h.stKind
    rerunDisplaced := h.rerunDisplaced
    gateKind := fun q => by
      by_cases hqr : q = r
      · subst hqr
        show (followedUp s q extra closes).gate q ≠ .none ↔ (s.kind q).afterPrimary = true
        rw [← h.gateKind q]
        cases hc : closes
        · simp [followedUp]
        · have := hcloses.1 hc
          simp [followedUp, this]
      · rw [hgate_ne q hqr]; exact h.gateKind q
    noFollowUpYet := fun h' => absurd h' hd
    primaryFrameAt := fun n f hf hp hrt hapf => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hfe⟩
      · exact h.primaryFrameAt n f hold hp hrt hapf
      · obtain ⟨hfeq, _⟩ := hextra f hfe
        rw [hfeq] at hp; cases hp
    primaryFrameOnce := fun q n hap => by
      by_cases hn : n = .A
      · subst hn
        show (List.filter _ ((followedUp s r extra closes).queue .A)).length ≤ 1
        simp only [followedUp, update_apply, ↓reduceIte, List.filter_append]
        have hnil : extra.filter (fun f => decide (f.req = q ∧ f.primary = true ∧ f.retry = false)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro f hf hc
          obtain ⟨hfeq, _⟩ := hextra f hf
          rw [hfeq] at hc; simp at hc
        rw [hnil, List.append_nil]
        exact h.primaryFrameOnce q .A hap
      · show (List.filter _ ((followedUp s r extra closes).queue n)).length ≤ 1
        simp only [followedUp, update_apply, hn, ↓reduceIte]
        exact h.primaryFrameOnce q n hap
    future := fun q n hf => by
      by_cases hqr : q = r
      · subst hqr
        exfalso
        simp only [Future, followedUp, update_apply, ↓reduceIte] at hf
        rcases hf.2 with hdf | ⟨hsp, hk⟩ | ⟨hsp, hk, _⟩ | ⟨href, _⟩
        · rw [h.deferredHeld q hdf] at hrel; cases hrel
        · have hap : (s.kind q).afterPrimary = true := by rcases hk with h' | h' <;> rw [h'] <;> rfl
          rw [h.resultHeld q hap (by rcases hsp with h' | h' <;> simp [h'])] at hrel; cases hrel
        · have hap : (s.kind q).afterPrimary = true := by rw [hk]; rfl
          rw [h.resultHeld q hap (by rcases hsp with h' | h' <;> simp [h'])] at hrel; cases hrel
        · cases href
      · obtain ⟨hq1, hq2⟩ := h.future q n (hfutne q n hqr hf)
        refine ⟨fun f hf' hnr => ?_, hq2⟩
        rcases (hqueue n f).1 hf' with hold | ⟨_, hfe⟩
        · exact hq1 f hold hnr
        · obtain ⟨hfeq, _⟩ := hextra f hfe
          rw [hfeq]
          show r ≤ q
          by_contra hlt
          exact hnotfut q n (by omega) (hfutne q n hqr hf)
    sorted := fun n => by
      by_cases hn : n = .A
      · subst hn
        simp only [followedUp, update_apply, ↓reduceIte]
        rw [List.pairwise_append]
        refine ⟨h.sorted .A, ?_, ?_⟩
        · apply List.pairwise_of_forall_mem_list
          intro f hf g hg _ _
          have hfr : f.req = r := by rw [(hextra f hf).1]
          have hgr : g.req = r := by rw [(hextra g hg).1]
          rw [hfr, hgr]
          exact Nat.le_refl r
        · intro f hf g hg hnf hng
          have hgr : g.req = r := by rw [(hextra g hg).1]
          rw [hgr]
          exact (hfutr g hg hng).1 f hf hnf
      · simp only [followedUp, update_apply, hn, ↓reduceIte]
        exact h.sorted n
    held := fun n hv f hf hnr => by
      rcases (hqueue n f).1 hf with hold | ⟨hnA, hfe⟩
      · exact h.held n hv f hold hnr
      · subst hnA
        obtain ⟨hfeq, _⟩ := hextra f hfe
        rw [hfeq]
        exact (hfutr f hfe hnr).2 hv
    inOrder := h.inOrder }

theorem mem_popped {q : Node → List Frame} {n m : Node} {f g : Frame} {rest : List Frame}
    (hq : q n = f :: rest) (hg : g ∈ update q n rest m) : g ∈ q m := by
  by_cases hmn : m = n
  · subst hmn; simp at hg; rw [hq]; exact List.mem_cons_of_mem f hg
  · simpa [hmn] using hg

theorem pairwise_popped {q : Node → List Frame} {n m : Node} {f : Frame} {rest : List Frame}
    {R : Frame → Frame → Prop} (hq : q n = f :: rest) (hs : (q m).Pairwise R) :
    (update q n rest m).Pairwise R := by
  by_cases hmn : m = n
  · subst hmn; simp only [update_apply, ↓reduceIte]; rw [hq] at hs; exact hs.of_cons
  · simpa [hmn] using hs

theorem filter_popped {q : Node → List Frame} {n m : Node} {f : Frame} {rest : List Frame}
    (P : Frame → Bool) (hq : q n = f :: rest) :
    ((update q n rest m).filter P).length ≤ ((q m).filter P).length := by
  by_cases hmn : m = n
  · subst hmn
    simp only [update_apply, ↓reduceIte, hq]
    rw [List.filter_cons]
    split <;> simp
  · simp [hmn]

theorem none_left_of_once {q : Node → List Frame} {n : Node} {f : Frame} {rest : List Frame}
    (P : Frame → Bool) (hq : q n = f :: rest) (hlen : ((q n).filter P).length ≤ 1)
    (hf : P f = true) : ∀ g ∈ rest, P g = false := by
  rw [hq] at hlen
  have := filter_length_le_of_sub P hlen hf
  intro g hg
  by_contra hc
  have : g ∈ rest.filter P := List.mem_filter.2 ⟨hg, by simpa using hc⟩
  simp_all

def appliedAt (s : State) (n : Node) (f : Frame) (rest : List Frame) : State :=
  { s with
    queue := update s.queue n rest
    legs := removeLeg s.legs f.req n
    st := if f.primary && !f.retry && (s.kind f.req).afterPrimary && s.st f.req = .sent
      then update s.st f.req .primary else s.st
    ver := if f.write then update s.ver n f.req else s.ver
    vretry := if f.write then update s.vretry n f.retry else s.vretry
    overtaken := if f.write then s.overtaken || decide (s.ver n > f.req) else s.overtaken
    late := if f.write then s.late || (decide (s.ver n > f.req) && (f.retry || s.vretry n))
      else s.late }

theorem inv_applied {s : State} (h : Invariant s) {n : Node} {f : Frame} {rest : List Frame}
    (hq : s.queue n = f :: rest) : Invariant (appliedAt s n f rest) := by
  have hfq : f ∈ s.queue n := by rw [hq]; exact List.mem_cons_self
  have hmem : ∀ m g, g ∈ (appliedAt s n f rest).queue m → g ∈ s.queue m :=
    fun m g hg => mem_popped hq hg
  set C := f.primary && !f.retry && (s.kind f.req).afterPrimary && s.st f.req = .sent with hC
  have hst : ∀ q, (appliedAt s n f rest).st q = if C = true ∧ q = f.req then .primary else s.st q := by
    intro q
    simp only [appliedAt, ← hC]
    by_cases hc : C = true <;> by_cases hqr : q = f.req <;> simp [hc, hqr]
  have hCfacts : C = true → f.primary = true ∧ f.retry = false ∧
      (s.kind f.req).afterPrimary = true ∧ s.st f.req = .sent := by
    intro hc; simp [hC] at hc; exact ⟨hc.1.1.1, hc.1.1.2, hc.1.2, hc.2⟩
  have hnoprimary : C = true → ∀ m g, g ∈ (appliedAt s n f rest).queue m → g.req = f.req →
      g.primary = true → g.retry = false → False := by
    intro hc m g hg hreq hp hrt
    obtain ⟨hfp, hfrt, hap, _⟩ := hCfacts hc
    have hfat := (h.primaryFrameAt n f hfq hfp hfrt hap).1
    have hgq := hmem m g hg
    have hgat := (h.primaryFrameAt m g hgq hp hrt (by rw [hreq]; exact hap)).1
    rw [hreq] at hgat
    have hmn : m = n := by rw [hgat, hfat]
    subst hmn
    have hnone := none_left_of_once (fun g => decide (g.req = f.req ∧ g.primary = true ∧ g.retry = false))
      hq (h.primaryFrameOnce f.req m hap) (by simp [hfp, hfrt])
    have hgrest : g ∈ rest := by simpa [appliedAt] using hg
    have := hnone g hgrest
    simp [hreq, hp, hrt] at this
  have hpend : ∀ q, Pending (appliedAt s n f rest) q ↔ Pending s q := by
    intro q
    unfold Pending
    rw [hst q]
    by_cases hc : C = true ∧ q = f.req
    · obtain ⟨hc, hqr⟩ := hc
      subst hqr
      simp [hc, (hCfacts hc).2.2.2]
    · simp [hc]
  have hstcases : ∀ q, (appliedAt s n f rest).st q = s.st q ∨
      ((appliedAt s n f rest).st q = .primary ∧ s.st q = .sent ∧ C = true ∧ q = f.req) := by
    intro q
    rw [hst q]
    by_cases hc : C = true ∧ q = f.req
    · obtain ⟨hc, hqr⟩ := hc
      refine Or.inr ⟨by simp [hc, hqr], ?_, hc, hqr⟩
      rw [hqr]; exact (hCfacts hc).2.2.2
    · left; simp [hc]
  have hfw : f.write = true → (s.kind f.req).isWrite = true := by
    intro hw; rw [← (h.frames n f hfq).2.2]; exact hw
  have hvereq : ∀ m, (appliedAt s n f rest).ver m = if f.write ∧ m = n then f.req else s.ver m := by
    intro m; by_cases hw : f.write = true <;> by_cases hmn : m = n <;> simp [appliedAt, hw, hmn]
  have hvretry : ∀ m, (appliedAt s n f rest).vretry m =
      if f.write ∧ m = n then f.retry else s.vretry m := by
    intro m; by_cases hw : f.write = true <;> by_cases hmn : m = n <;> simp [appliedAt, hw, hmn]
  have hfutiff : ∀ q m, Future (appliedAt s n f rest) q m → Future s q m := by
    intro q m hf
    obtain ⟨hw, hcl⟩ := hf
    refine ⟨hw, ?_⟩
    rcases hstcases q with heq | ⟨hp, hsent, _, _⟩
    · have heq' : (appliedAt s n f rest).st q = s.st q := heq
      rw [heq'] at hcl
      exact hcl
    · rw [hp] at hcl
      rcases hcl with hd | ⟨_, hk⟩ | ⟨_, hk, hm⟩ | hfu
      · cases hd
      · exact Or.inr (Or.inl ⟨Or.inl hsent, hk⟩)
      · exact Or.inr (Or.inr (Or.inl ⟨Or.inl hsent, hk, hm⟩))
      · exact Or.inr (Or.inr (Or.inr hfu))
  exact {
    taken := h.taken
    untaken := fun q hq' => by
      have := h.untaken q hq'
      have hne : ¬(C = true ∧ q = f.req) := by
        rintro ⟨hc, hqr⟩
        have := (hCfacts hc).2.2.2
        rw [← hqr] at this
        rw [(h.untaken q hq').2.1] at this; cases this
      refine ⟨this.1, by rw [hst q]; simp [hne, this.2.1], this.2.2.1, this.2.2.2.1, this.2.2.2.2.1,
        this.2.2.2.2.2⟩
    latest := h.latest
    frames := fun m g hg => h.frames m g (hmem m g hg)
    ver := fun m hm => by
      rw [hvereq m] at hm ⊢
      split
      · rename_i hc
        have := h.frames n f hfq
        exact ⟨this.2.1, hfw hc.1⟩
      · rename_i hc; simp only [hc, ↓reduceIte] at hm; exact h.ver m hm
    viewNew := h.viewNew
    dviewNew := h.dviewNew
    downward := h.downward
    chain := h.chain
    inlineChain := h.inlineChain
    inlineKind := fun q hq' => by
      obtain ⟨hk, hnd, hnn⟩ := h.inlineKind q hq'
      rcases hstcases q with heq | ⟨hp, _, _, _⟩
      · exact ⟨hk, by rw [heq]; exact hnd, by rw [heq]; exact hnn⟩
      · exact ⟨hk, by rw [hp]; simp, by rw [hp]; simp⟩
    deferredHeld := fun q hq' => by
      rcases hstcases q with heq | ⟨hp, _, _, _⟩
      · exact h.deferredHeld q (by rw [← heq]; exact hq')
      · rw [hp] at hq'; cases hq'
    resultHeld := fun q hap hq' => by
      rcases hstcases q with heq | ⟨_, hsent, _, _⟩
      · exact h.resultHeld q hap (by rw [← heq]; exact hq')
      · exact h.resultHeld q hap (by simp [hsent])
    waitsCover := fun q2 q hq2 hq1 hqq => by
      rcases hstcases q2 with heq | ⟨hp, _, _, _⟩
      · exact h.waitsCover q2 q (by rw [← heq]; exact hq2) hq1 hqq
      · rw [hp] at hq2; cases hq2
    afterCover := h.afterCover
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := fun q2 q hd hn hi hq1 hqq => by
      rcases hstcases q2 with heq | ⟨_, hsent, _, _⟩
      · exact h.dispatchedAfter q2 q (by rw [← heq]; exact hd) (by rw [← heq]; exact hn) hi hq1 hqq
      · exact h.dispatchedAfter q2 q (by simp [hsent]) (by simp [hsent]) hi hq1 hqq
    framesReleased := fun m g hg hc => h.framesReleased m g (hmem m g hg) hc
    refusedReleased := h.refusedReleased
    refusedWrite := h.refusedWrite
    noRefusalYet := h.noRefusalYet
    gateOpen := fun q hap hp => h.gateOpen q hap ((hpend q).1 hp)
    noResultFrameYet := fun q m g hg hreq hap hp hprim hrt =>
      h.noResultFrameYet q m g (hmem m g hg) hreq hap ((hpend q).1 hp) hprim hrt
    resultFrameOnce := fun q m hmA hap =>
      Nat.le_trans (filter_popped _ hq) (h.resultFrameOnce q m hmA hap)
    resultFramePending := fun q m g hg hreq hap hd hprim hrt =>
      h.resultFramePending q m g (hmem m g hg) hreq hap hd hprim hrt
    gated := h.gated
    sup := h.sup
    stKind := fun q hq' => by
      rcases hstcases q with heq | ⟨_, _, hc, hqr⟩
      · exact h.stKind q (by rw [← heq]; exact hq')
      · rw [hqr]; exact (hCfacts hc).2.2.1
    rerunDisplaced := fun q hq' => by
      rcases hstcases q with heq | ⟨hp, _, _, _⟩
      · exact h.rerunDisplaced q (by rw [← heq]; exact hq')
      · rw [hp] at hq'; cases hq'
    gateKind := h.gateKind
    noFollowUpYet := h.noFollowUpYet
    primaryFrameAt := fun m g hg hp hrt hap => by
      have hgq := hmem m g hg
      have := h.primaryFrameAt m g hgq hp hrt hap
      refine ⟨this.1, ?_⟩
      rcases hstcases g.req with heq | ⟨_, _, hc, hqr⟩
      · rw [heq]; exact this.2
      · exact absurd (hnoprimary hc m g hg hqr hp hrt) id
    primaryFrameOnce := fun q m hap =>
      Nat.le_trans (filter_popped _ hq) (h.primaryFrameOnce q m hap)
    future := fun q m hf => by
      have hf' := hfutiff q m hf
      obtain ⟨hq1, hq2⟩ := h.future q m hf'
      refine ⟨fun g hg hnr => hq1 g (hmem m g hg) hnr, fun hv => ?_⟩
      rw [hvereq m]
      rw [hvretry m] at hv
      split
      · rename_i hc
        obtain ⟨hw, hmn⟩ := hc
        subst hmn
        simp only [hw, and_self, ↓reduceIte] at hv
        exact hq1 f hfq ⟨hw, hv⟩
      · rename_i hc; simp only [hc, ↓reduceIte] at hv; exact hq2 hv
    sorted := fun m => pairwise_popped hq (h.sorted m)
    held := fun m hv g hg hnr => by
      rw [hvretry m] at hv
      rw [hvereq m]
      split
      · rename_i hc
        obtain ⟨hw, hmn⟩ := hc
        subst hmn
        simp only [hw, and_self, ↓reduceIte] at hv
        have hs := h.sorted m
        rw [hq] at hs
        have hgrest : g ∈ rest := by simpa [appliedAt] using hg
        exact (List.pairwise_cons.1 hs).1 g hgrest ⟨hw, hv⟩ hnr
      · rename_i hc; simp only [hc, ↓reduceIte] at hv; exact h.held m hv g (hmem m g hg) hnr
    inOrder := fun hov => by
      simp only [appliedAt] at hov ⊢
      by_cases hw : f.write = true
      · simp only [hw, ↓reduceIte, Bool.or_eq_true, decide_eq_true_eq, Bool.and_eq_true] at hov ⊢
        rcases hov with hov | hgt
        · exact Or.inl (h.inOrder hov)
        · right
          refine ⟨hgt, ?_⟩
          by_contra hc
          simp only [not_or, Bool.not_eq_true] at hc
          have := h.held n hc.2 f hfq ⟨hw, hc.1⟩
          omega
      · simp only [hw] at hov ⊢
        exact h.inOrder hov }

def refusedPrimary (s : State) (n : Node) (f : Frame) (rest : List Frame) : State :=
  { s with queue := update s.queue n rest, legs := removeLeg s.legs f.req n,
           st := update s.st f.req .rerun }

theorem disp_ne_none_of_node {d : Disp} {n : Node} (h : d.node = some n) : d ≠ .none := by
  rintro rfl; simp [Disp.node] at h

theorem inv_refusedPrimary {s : State} (h : Invariant s) {n : Node} {f : Frame}
    {rest : List Frame} (hq : s.queue n = f :: rest) (hd : s.displaced.node = some n)
    (hp : f.primary = true) (hrt : f.retry = false) (hap : (s.kind f.req).afterPrimary = true) :
    Invariant (refusedPrimary s n f rest) := by
  have hfq : f ∈ s.queue n := by rw [hq]; exact List.mem_cons_self
  have hmem : ∀ m g, g ∈ (refusedPrimary s n f rest).queue m → g ∈ s.queue m :=
    fun m g hg => mem_popped hq hg
  obtain ⟨hfat, hsent⟩ := h.primaryFrameAt n f hfq hp hrt hap
  have hheld := h.resultHeld f.req hap (by simp [hsent])
  have hgate := h.gateOpen f.req hap (by simp [Pending, hsent])
  have hstne : ∀ q, q ≠ f.req → (refusedPrimary s n f rest).st q = s.st q := by
    intro q hq'; simp [refusedPrimary, hq']
  have hstr : (refusedPrimary s n f rest).st f.req = .rerun := by simp [refusedPrimary]
  have hnoprimary : ∀ m g, g ∈ (refusedPrimary s n f rest).queue m → g.req = f.req →
      g.primary = true → g.retry = false → False := by
    intro m g hg hreq hgp hgrt
    have hgq := hmem m g hg
    have hgat := (h.primaryFrameAt m g hgq hgp hgrt (by rw [hreq]; exact hap)).1
    rw [hreq] at hgat
    have hmn : m = n := by rw [hgat, hfat]
    subst hmn
    have hnone := none_left_of_once (fun g => decide (g.req = f.req ∧ g.primary = true ∧ g.retry = false))
      hq (h.primaryFrameOnce f.req m hap) (by simp [hp, hrt])
    have hgrest : g ∈ rest := by simpa [refusedPrimary] using hg
    have := hnone g hgrest
    simp [hreq, hgp, hgrt] at this
  have hpend : ∀ q, Pending (refusedPrimary s n f rest) q ↔ Pending s q := by
    intro q
    by_cases hqr : q = f.req
    · subst hqr; simp [Pending, hstr, hsent]
    · simp [Pending, hstne q hqr]
  have hfutiff : ∀ q m, Future (refusedPrimary s n f rest) q m → Future s q m := by
    intro q m hf
    by_cases hqr : q = f.req
    · subst hqr
      exfalso
      obtain ⟨_, hcl⟩ := hf
      rw [hstr] at hcl
      rcases hcl with hc | ⟨hc, _⟩ | ⟨hc, _⟩ | ⟨href, _⟩
      · cases hc
      · rcases hc with hc | hc <;> cases hc
      · rcases hc with hc | hc <;> cases hc
      · change s.refused f.req = true at href; rw [hgate.2] at href; cases href
    · obtain ⟨hw, hcl⟩ := hf
      have : (refusedPrimary s n f rest).st q = s.st q := hstne q hqr
      rw [this] at hcl
      exact ⟨hw, hcl⟩
  exact {
    taken := h.taken
    untaken := fun q hq' => by
      have := h.untaken q hq'
      have hne : q ≠ f.req := by rintro rfl; rw [this.2.1] at hsent; cases hsent
      exact ⟨this.1, by rw [hstne q hne]; exact this.2.1, this.2.2.1, this.2.2.2.1,
        this.2.2.2.2.1, this.2.2.2.2.2⟩
    latest := h.latest
    frames := fun m g hg => h.frames m g (hmem m g hg)
    ver := h.ver
    viewNew := h.viewNew
    dviewNew := h.dviewNew
    downward := h.downward
    chain := h.chain
    inlineChain := h.inlineChain
    inlineKind := fun q hq' => by
      obtain ⟨hk, hnd, hnn⟩ := h.inlineKind q hq'
      by_cases hqr : q = f.req
      · subst hqr; exact ⟨hk, by rw [hstr]; simp, by rw [hstr]; simp⟩
      · exact ⟨hk, by rw [hstne q hqr]; exact hnd, by rw [hstne q hqr]; exact hnn⟩
    deferredHeld := fun q hq' => by
      by_cases hqr : q = f.req
      · subst hqr; rw [hstr] at hq'; cases hq'
      · exact h.deferredHeld q (by rw [← hstne q hqr]; exact hq')
    resultHeld := fun q hapq hq' => by
      by_cases hqr : q = f.req
      · subst hqr; exact hheld
      · exact h.resultHeld q hapq (by rw [← hstne q hqr]; exact hq')
    waitsCover := fun q2 q hq2 hq1 hqq => by
      by_cases hqr : q2 = f.req
      · subst hqr; rw [hstr] at hq2; cases hq2
      · exact h.waitsCover q2 q (by rw [← hstne q2 hqr]; exact hq2) hq1 hqq
    afterCover := h.afterCover
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := fun q2 q hdd hn hi hq1 hqq => by
      by_cases hqr : q2 = f.req
      · subst hqr; exact h.dispatchedAfter _ q (by simp [hsent]) (by simp [hsent]) hi hq1 hqq
      · exact h.dispatchedAfter q2 q (by rw [← hstne q2 hqr]; exact hdd)
          (by rw [← hstne q2 hqr]; exact hn) hi hq1 hqq
    framesReleased := fun m g hg hc => h.framesReleased m g (hmem m g hg) hc
    refusedReleased := h.refusedReleased
    refusedWrite := h.refusedWrite
    noRefusalYet := h.noRefusalYet
    gateOpen := fun q hapq hpq => h.gateOpen q hapq ((hpend q).1 hpq)
    noResultFrameYet := fun q m g hg hreq hapq hpq hprim hgrt =>
      h.noResultFrameYet q m g (hmem m g hg) hreq hapq ((hpend q).1 hpq) hprim hgrt
    resultFrameOnce := fun q m hmA hapq =>
      Nat.le_trans (filter_popped _ hq) (h.resultFrameOnce q m hmA hapq)
    resultFramePending := fun q m g hg hreq hapq hdm hprim hgrt =>
      h.resultFramePending q m g (hmem m g hg) hreq hapq hdm hprim hgrt
    gated := h.gated
    sup := h.sup
    stKind := fun q hq' => by
      by_cases hqr : q = f.req
      · subst hqr; exact hap
      · exact h.stKind q (by rw [← hstne q hqr]; exact hq')
    rerunDisplaced := fun _ _ => disp_ne_none_of_node hd
    gateKind := h.gateKind
    noFollowUpYet := h.noFollowUpYet
    primaryFrameAt := fun m g hg hgp hgrt hapg => by
      have := h.primaryFrameAt m g (hmem m g hg) hgp hgrt hapg
      by_cases hqr : g.req = f.req
      · exact absurd (hnoprimary m g hg hqr hgp hgrt) id
      · exact ⟨this.1, by rw [hstne _ hqr]; exact this.2⟩
    primaryFrameOnce := fun q m hapq =>
      Nat.le_trans (filter_popped _ hq) (h.primaryFrameOnce q m hapq)
    future := fun q m hf => by
      obtain ⟨hq1, hq2⟩ := h.future q m (hfutiff q m hf)
      exact ⟨fun g hg hnr => hq1 g (hmem m g hg) hnr, hq2⟩
    sorted := fun m => pairwise_popped hq (h.sorted m)
    held := fun m hv g hg hnr => h.held m hv g (hmem m g hg) hnr
    inOrder := h.inOrder }

def againNodes (s : State) (r : Nat) : Node → Bool :=
  if s.kind r = .get then fun m => m = (owners .new s.displaced).1 else ownerSet .new s.displaced

def refusedRetried (s : State) (n : Node) (f : Frame) (rest : List Frame) : State :=
  { s with view := .new,
           queue := enqueue (update s.queue n rest) (againNodes s f.req) f.req (s.kind f.req)
             (some (owners .new s.displaced).1) true,
           legs := addLegs (removeLeg s.legs f.req n) f.req (againNodes s f.req),
           released := update s.released f.req true }

def refusedRetriedCore (s : State) (n : Node) (f : Frame) (rest : List Frame) : State :=
  { s with view := .new,
           queue := enqueue (update s.queue n rest) (againNodes s f.req) f.req (s.kind f.req)
             (some (owners .new s.displaced).1) true,
           legs := addLegs (removeLeg s.legs f.req n) f.req (againNodes s f.req) }

theorem inv_refusedRetried {s : State} (h : Invariant s) {n : Node} {f : Frame}
    {rest : List Frame} (hq : s.queue n = f :: rest) (hd : s.displaced.node = some n)
    (hap : (s.kind f.req).afterPrimary = false) : Invariant (refusedRetried s n f rest) := by
  have hfq : f ∈ s.queue n := by rw [hq]; exact List.mem_cons_self
  have hrel := h.framesReleased n f hfq (Or.inr (Or.inr hap))
  have hfr := h.frames n f hfq
  have hreleq : update s.released f.req true = s.released := by
    funext q; by_cases hqr : q = f.req <;> simp [hqr, hrel]
  have hcore : refusedRetried s n f rest = refusedRetriedCore s n f rest := by
    unfold refusedRetried refusedRetriedCore; rw [hreleq]
  rw [hcore]
  have hqueue : ∀ m g, g ∈ (refusedRetriedCore s n f rest).queue m → g ∈ s.queue m ∨
      (g = ⟨f.req, (s.kind f.req).isWrite, decide (some (owners .new s.displaced).1 = some m), true⟩) := by
    intro m g hg
    rcases mem_enqueue.1 hg with hold | ⟨_, hnew⟩
    · exact Or.inl (mem_popped hq hold)
    · exact Or.inr hnew
  have hfutiff : ∀ q m, Future (refusedRetriedCore s n f rest) q m → Future s q m :=
    fun q m hf => hf
  exact {
    taken := h.taken
    untaken := h.untaken
    latest := h.latest
    frames := fun m g hg => by
      rcases hqueue m g hg with hold | rfl
      · exact h.frames m g hold
      · exact ⟨hfr.1, hfr.2.1, rfl⟩
    ver := h.ver
    viewNew := fun _ => disp_ne_none_of_node hd
    dviewNew := fun _ _ => rfl
    downward := h.downward
    chain := h.chain
    inlineChain := h.inlineChain
    inlineKind := h.inlineKind
    deferredHeld := h.deferredHeld
    resultHeld := h.resultHeld
    waitsCover := h.waitsCover
    afterCover := h.afterCover
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := h.dispatchedAfter
    framesReleased := fun m g hg hc => by
      rcases hqueue m g hg with hold | rfl
      · exact h.framesReleased m g hold hc
      · exact hrel
    refusedReleased := h.refusedReleased
    refusedWrite := h.refusedWrite
    noRefusalYet := h.noRefusalYet
    gateOpen := h.gateOpen
    noResultFrameYet := fun q m g hg hreq hapq hpq hprim hgrt => by
      rcases hqueue m g hg with hold | rfl
      · exact h.noResultFrameYet q m g hold hreq hapq hpq hprim hgrt
      · cases hgrt
    resultFrameOnce := fun q m hmA hapq => by
      show (List.filter _ (enqueue (update s.queue n rest) (againNodes s f.req) f.req (s.kind f.req)
        (some (owners .new s.displaced).1) true m)).length ≤ 1
      rw [filter_enqueue_of_not _ (fun _ => by simp)]
      exact Nat.le_trans (filter_popped _ hq) (h.resultFrameOnce q m hmA hapq)
    resultFramePending := fun q m g hg hreq hapq hdm hprim hgrt => by
      rcases hqueue m g hg with hold | rfl
      · exact h.resultFramePending q m g hold hreq hapq hdm hprim hgrt
      · cases hgrt
    gated := h.gated
    sup := h.sup
    stKind := h.stKind
    rerunDisplaced := h.rerunDisplaced
    gateKind := h.gateKind
    noFollowUpYet := h.noFollowUpYet
    primaryFrameAt := fun m g hg hgp hgrt hapg => by
      rcases hqueue m g hg with hold | rfl
      · exact h.primaryFrameAt m g hold hgp hgrt hapg
      · cases hgrt
    primaryFrameOnce := fun q m hapq => by
      show (List.filter _ (enqueue (update s.queue n rest) (againNodes s f.req) f.req (s.kind f.req)
        (some (owners .new s.displaced).1) true m)).length ≤ 1
      rw [filter_enqueue_of_not _ (fun _ => by simp)]
      exact Nat.le_trans (filter_popped _ hq) (h.primaryFrameOnce q m hapq)
    future := fun q m hf => by
      obtain ⟨hq1, hq2⟩ := h.future q m (hfutiff q m hf)
      refine ⟨fun g hg hnr => ?_, hq2⟩
      rcases hqueue m g hg with hold | rfl
      · exact hq1 g hold hnr
      · exact absurd hnr.2 (by simp)
    sorted := fun m => enqueue_pairwise (pairwise_popped hq (h.sorted m))
      (fun _ _ _ _ _ hrt => by cases hrt)
    held := fun m hv g hg hnr => by
      rcases hqueue m g hg with hold | rfl
      · exact h.held m hv g hold hnr
      · exact absurd hnr.2 (by simp)
    inOrder := h.inOrder }

def refusedLeg (s : State) (n : Node) (f : Frame) (rest : List Frame) : State :=
  { s with queue := update s.queue n rest, legs := removeLeg s.legs f.req n,
           refused := if f.write && !f.retry then update s.refused f.req true else s.refused }

theorem inv_refusedLeg {s : State} (h : Invariant s) {n : Node} {f : Frame}
    {rest : List Frame} (hq : s.queue n = f :: rest) (hd : s.displaced.node = some n)
    (hcond : f.primary = false ∨ f.retry = true) : Invariant (refusedLeg s n f rest) := by
  have hfq : f ∈ s.queue n := by rw [hq]; exact List.mem_cons_self
  have hmem : ∀ m g, g ∈ (refusedLeg s n f rest).queue m → g ∈ s.queue m :=
    fun m g hg => mem_popped hq hg
  have hrel := h.framesReleased n f hfq (by rcases hcond with h' | h' <;> simp [h'])
  have hfr := h.frames n f hfq
  have hnA := disp_node_ne_A hd
  have hddisp := disp_ne_none_of_node hd
  set c := f.write && !f.retry with hc
  have hrefq : ∀ q, (refusedLeg s n f rest).refused q = true →
      s.refused q = true ∨ (q = f.req ∧ f.write = true ∧ f.retry = false) := by
    intro q hq'
    simp only [refusedLeg, ← hc] at hq'
    by_cases hcc : c = true
    · simp only [hcc, ↓reduceIte, update_apply] at hq'
      by_cases hqr : q = f.req
      · right; simp [hc] at hcc; exact ⟨hqr, hcc⟩
      · simp [hqr] at hq'; exact Or.inl hq'
    · simp only [hcc] at hq'; exact Or.inl (by simpa using hq')
  have hrefne : ∀ q, q ≠ f.req → (refusedLeg s n f rest).refused q = s.refused q := by
    intro q hq'; simp only [refusedLeg, ← hc]; by_cases hcc : c = true <;> simp [hcc, hq']
  have hnewref : f.write = true → f.retry = false →
      f.primary = false ∧ (s.kind f.req).isWrite = true ∧
        ((s.kind f.req).afterPrimary = true → ¬ Pending s f.req) ∧
        (s.gate f.req ≠ .none → s.gate f.req = .open ∧ s.refused f.req = false) ∧
        (∀ g ∈ rest, g.req = f.req → g.primary = false → g.retry = false →
          (s.kind f.req).afterPrimary = true → False) := by
    intro hw hrt
    have hprim : f.primary = false := by rcases hcond with h' | h' <;> simp_all
    refine ⟨hprim, by rw [← hfr.2.2]; exact hw, ?_, ?_, ?_⟩
    · intro hap hp; exact h.noResultFrameYet f.req n f hfq rfl hap hp hprim hrt
    · intro hg
      exact h.resultFramePending f.req n f hfq rfl ((h.gateKind f.req).1 hg) hd hprim hrt
    · intro g hg hreq hgp hgrt hap
      have hnone := none_left_of_once
        (fun g => decide (g.req = f.req ∧ g.primary = false ∧ g.retry = false))
        hq (h.resultFrameOnce f.req n hnA hap) (by simp [hprim, hrt])
      have := hnone g hg
      simp [hreq, hgp, hgrt] at this
  have hfutiff : ∀ q m, Future (refusedLeg s n f rest) q m →
      Future s q m ∨ (q = f.req ∧ f.write = true ∧ f.retry = false ∧ s.gate f.req = .open ∧
        s.sup f.req = false ∧ m = .A) := by
    intro q m hf
    obtain ⟨hw, hcl⟩ := hf
    rcases hcl with hcl | hcl | hcl | ⟨href, hg, hsup, hm⟩
    · exact Or.inl ⟨hw, Or.inl hcl⟩
    · exact Or.inl ⟨hw, Or.inr (Or.inl hcl)⟩
    · exact Or.inl ⟨hw, Or.inr (Or.inr (Or.inl hcl))⟩
    · rcases hrefq q href with hold | ⟨hqr, hfw, hfrt⟩
      · exact Or.inl ⟨hw, Or.inr (Or.inr (Or.inr ⟨hold, hg, hsup, hm⟩))⟩
      · subst hqr; exact Or.inr ⟨rfl, hfw, hfrt, hg, hsup, hm⟩
  exact {
    taken := h.taken
    untaken := fun q hq' => by
      have := h.untaken q hq'
      have hne : q ≠ f.req := by rintro rfl; exact hq' ⟨hfr.1, hfr.2.1⟩
      exact ⟨this.1, this.2.1, this.2.2.1, this.2.2.2.1, by rw [hrefne q hne]; exact this.2.2.2.2.1,
        this.2.2.2.2.2⟩
    latest := h.latest
    frames := fun m g hg => h.frames m g (hmem m g hg)
    ver := h.ver
    viewNew := h.viewNew
    dviewNew := h.dviewNew
    downward := h.downward
    chain := h.chain
    inlineChain := h.inlineChain
    inlineKind := h.inlineKind
    deferredHeld := h.deferredHeld
    resultHeld := h.resultHeld
    waitsCover := h.waitsCover
    afterCover := h.afterCover
    waitsLt := h.waitsLt
    afterLt := h.afterLt
    dispatchedAfter := h.dispatchedAfter
    framesReleased := fun m g hg hc' => h.framesReleased m g (hmem m g hg) hc'
    refusedReleased := fun q hq' => by
      rcases hrefq q hq' with hold | ⟨hqr, _, _⟩
      · exact h.refusedReleased q hold
      · rw [hqr]; exact hrel
    refusedWrite := fun q hq' => by
      rcases hrefq q hq' with hold | ⟨hqr, hw, hrt⟩
      · exact h.refusedWrite q hold
      · rw [hqr]; exact (hnewref hw hrt).2.1
    noRefusalYet := fun h' => absurd h' hddisp
    gateOpen := fun q hap hp => by
      have := h.gateOpen q hap hp
      by_cases hqr : q = f.req
      · subst hqr
        by_cases hcc : f.write = true ∧ f.retry = false
        · exact absurd hp ((hnewref hcc.1 hcc.2).2.2.1 hap)
        · refine ⟨this.1, ?_⟩
          cases hr' : (refusedLeg s n f rest).refused f.req
          · rfl
          · rcases hrefq _ hr' with hold | ⟨_, hw, hrt⟩
            · rw [this.2] at hold; cases hold
            · exact absurd ⟨hw, hrt⟩ hcc
      · exact ⟨this.1, by rw [hrefne q hqr]; exact this.2⟩
    noResultFrameYet := fun q m g hg hreq hap hp hprim hgrt =>
      h.noResultFrameYet q m g (hmem m g hg) hreq hap hp hprim hgrt
    resultFrameOnce := fun q m hmA hap =>
      Nat.le_trans (filter_popped _ hq) (h.resultFrameOnce q m hmA hap)
    resultFramePending := fun q m g hg hreq hap hdm hprim hgrt => by
      change s.displaced.node = some m at hdm
      have hmn : m = n := by rw [hd] at hdm; exact (Option.some.inj hdm).symm
      subst hmn
      have hgq := hmem m g hg
      have := h.resultFramePending q m g hgq hreq hap hdm hprim hgrt
      by_cases hqr : q = f.req
      · subst hqr
        by_cases hcc : f.write = true ∧ f.retry = false
        · exfalso
          have hgrest : g ∈ rest := by simpa [refusedLeg] using hg
          exact (hnewref hcc.1 hcc.2).2.2.2.2 g hgrest hreq hprim hgrt hap
        · refine ⟨this.1, ?_⟩
          cases hr' : (refusedLeg s m f rest).refused f.req
          · rfl
          · rcases hrefq _ hr' with hold | ⟨_, hw, hrt⟩
            · rw [this.2] at hold; cases hold
            · exact absurd ⟨hw, hrt⟩ hcc
      · exact ⟨this.1, by rw [hrefne q hqr]; exact this.2⟩
    gated := fun q hq' hg => by
      rcases hrefq q hq' with hold | ⟨hqr, hw, hrt⟩
      · exact h.gated q hold hg
      · subst hqr; exact ((hnewref hw hrt).2.2.2.1 hg).1
    sup := h.sup
    stKind := h.stKind
    rerunDisplaced := h.rerunDisplaced
    gateKind := h.gateKind
    noFollowUpYet := fun h' => absurd h' hddisp
    primaryFrameAt := fun m g hg hgp hgrt hapg => h.primaryFrameAt m g (hmem m g hg) hgp hgrt hapg
    primaryFrameOnce := fun q m hapq =>
      Nat.le_trans (filter_popped _ hq) (h.primaryFrameOnce q m hapq)
    future := fun q m hf => by
      rcases hfutiff q m hf with hold | ⟨hqr, _, _, hg, hsup, hm⟩
      · obtain ⟨hq1, hq2⟩ := h.future q m hold
        exact ⟨fun g hg' hnr => hq1 g (hmem m g hg') hnr, hq2⟩
      · subst hqr hm
        refine ⟨fun g hg' hnr => ?_, fun hv => ?_⟩
        · have hgq := hmem _ g hg'
          obtain ⟨hg1, hg2, hgw⟩ := h.frames _ g hgq
          by_contra hlt
          have := h.sup f.req g.req hg (by omega) hg2 (by rw [← hgw]; exact hnr.1)
          rw [hsup] at this; cases this
        · change s.ver .A ≤ f.req
          by_contra hlt
          have hv0 : s.ver .A ≠ 0 := by omega
          obtain ⟨hv1, hv2⟩ := h.ver .A hv0
          have := h.sup f.req (s.ver .A) hg (by omega) hv1 hv2
          rw [hsup] at this; cases this
    sorted := fun m => pairwise_popped hq (h.sorted m)
    held := fun m hv g hg hnr => h.held m hv g (hmem m g hg) hnr
    inOrder := h.inOrder }

theorem pending_spec {s : State} : pending s = (if s.latest ≠ 0 ∧ s.released s.latest = false
    then some s.latest else none) := by
  unfold pending; by_cases h1 : s.latest = 0 <;> cases h2 : s.released s.latest <;> simp_all

theorem all_released_of_no_pending {s : State} (h : Invariant s) (hp : pending s = none) :
    ∀ q, s.released q = true := by
  intro q
  cases hq : s.released q
  · obtain ⟨hl0, _, hlrel⟩ := h.chain q hq
    rw [pending_spec] at hp
    simp [hl0, hlrel] at hp
  · rfl

theorem inv_read {s : State} (h : Invariant s) {k : Kind} (hk : k ≠ .none) :
    Invariant (read s k) := by
  set r := s.next with hr
  have hr1 : 1 ≤ r := by have := h.latest; omega
  have hun := h.untaken r (by omega)
  have hkr : s.kind r = .none := by
    by_contra hc; have := (h.taken r).1 hc; omega
  set pend := pending s with hpend
  have hpendsome : ∀ w, pend = some w → w = s.latest ∧ s.latest ≠ 0 ∧ s.released s.latest = false := by
    intro w hw
    rw [hpend, pending_spec] at hw
    split at hw
    · rename_i hc; cases hw; exact ⟨rfl, hc⟩
    · cases hw
  have hpendnone : pend = none → ∀ q, s.released q = true :=
    fun hp => all_released_of_no_pending h hp
  have hunrel_pend : ∀ q, s.released q = false → pend = some s.latest ∧ q ≤ s.latest := by
    intro q hq
    obtain ⟨hl0, hql, hlrel⟩ := h.chain q hq
    refine ⟨?_, hql⟩
    rw [hpend, pending_spec]; simp [hl0, hlrel]
  set inl := (k = .incr && read.waitsInline s) with hinl
  set registers := (pend.isSome || k.afterPrimary) with hregisters
  set defer := (pend.isSome && !inl) with hdefer
  have hinl_incr : inl = true → k = .incr := by
    intro hi; simp [hinl] at hi; exact hi.1
  have hinl_pend : inl = true → ∀ w, pend = some w → s.inline w = true := by
    intro hi w hw
    simp only [hinl, Bool.and_eq_true, decide_eq_true_eq] at hi
    have := hi.2
    unfold read.waitsInline at this
    rw [← hpend, hw] at this
    exact this
  have hreleased_r : (!registers || (!defer && !k.afterPrimary)) = true → pend = none := by
    intro hrel
    cases hp : pend with
    | none => rfl
    | some w =>
      exfalso
      simp only [hregisters, hdefer, hp, Option.isSome_some, Bool.true_or, Bool.not_true,
        Bool.false_or, Bool.true_and, Bool.not_not, Bool.and_eq_true, Bool.not_eq_true'] at hrel
      have := hinl_incr hrel.1
      rw [this] at hrel
      simp [Kind.afterPrimary] at hrel
  have hregdefer : defer = true → registers = true := by
    intro hd; simp only [hdefer, Bool.and_eq_true] at hd; simp [hregisters, hd.1]
  have hnotdefer : defer = false → pend = none ∨ inl = true := by
    intro hd
    cases hp : pend with
    | none => exact Or.inl rfl
    | some w => right; simp only [hdefer, hp, Option.isSome_some, Bool.true_and,
        Bool.not_eq_false'] at hd; exact hd
  have hrelr : (read s k).released r = (!registers || (!defer && !k.afterPrimary)) := by
    simp [read, ← hr, ← hpend, ← hinl, ← hregisters, ← hdefer]
  have hrelne : ∀ q, q ≠ r → (read s k).released q = s.released q := by
    intro q hq; simp [read, ← hr, hq]
  have hkindr : (read s k).kind r = k := by simp [read, ← hr]
  have hkindne : ∀ q, q ≠ r → (read s k).kind q = s.kind q := by
    intro q hq; simp [read, ← hr, hq]
  have hstr : (read s k).st r = if defer then .deferred else .sent := by
    simp [read, ← hr, ← hpend, ← hinl, ← hdefer]
  have hstne : ∀ q, q ≠ r → (read s k).st q = s.st q := by intro q hq; simp [read, ← hr, hq]
  have hinliner : (read s k).inline r = inl := by simp [read, ← hr, ← hinl]
  have hinlinene : ∀ q, q ≠ r → (read s k).inline q = s.inline q := by
    intro q hq; simp [read, ← hr, hq]
  have hgater : (read s k).gate r = if k.afterPrimary then .open else .none := by
    simp [read, ← hr]
  have hgatene : ∀ q, q ≠ r → (read s k).gate q = s.gate q := by intro q hq; simp [read, ← hr, hq]
  have hrefusedne : ∀ q, q ≠ r → (read s k).refused q = s.refused q := fun q _ => rfl
  have hdviewr : (read s k).dview r = s.view := by simp [read, ← hr]
  have hdviewne : ∀ q, q ≠ r → (read s k).dview q = s.dview q := by
    intro q hq; simp [read, ← hr, hq]
  have hwaitsr : (read s k).waits r = if defer then pend else none := by
    simp [read, ← hr, ← hpend, ← hinl, ← hdefer]
  have hwaitsne : ∀ q, q ≠ r → (read s k).waits q = s.waits q := by
    intro q hq; simp [read, ← hr, hq]
  have hafterr : (read s k).after r = if inl then pend else none := by
    simp [read, ← hr, ← hpend, ← hinl]
  have hafterne : ∀ q, q ≠ r → (read s k).after q = s.after q := by
    intro q hq; simp [read, ← hr, hq]
  have hlatest : (read s k).latest = if registers then r else s.latest := by
    simp [read, ← hr, ← hpend, ← hregisters]
  have hsup : ∀ q, (read s k).sup q = if k.isWrite then s.sup q || s.gate q = .open else s.sup q := by
    intro q; by_cases hw : k.isWrite = true <;> simp [read, hw]
  have hsupmono : ∀ q, s.sup q = true → (read s k).sup q = true := by
    intro q hq; rw [hsup q]; split <;> simp [hq]
  have hqueue : ∀ n f, f ∈ (read s k).queue n ↔ f ∈ s.queue n ∨
      (defer = false ∧ firstLegs s k n = true ∧
        f = ⟨r, k.isWrite, decide (some (owners s.view s.displaced).1 = some n), false⟩) := by
    intro n f
    simp only [read, ← hr, ← hpend, ← hinl, ← hdefer]
    cases hd : defer
    · simp only [Bool.false_eq_true, ↓reduceIte, true_and]
      exact mem_enqueue
    · simp
  have hframe_lt : ∀ n f, f ∈ s.queue n → f.req ≠ r := by
    intro n f hf; have := (h.frames n f hf).2.1; omega
  have hreq_lt : ∀ q, s.released q = false → q < r := by
    intro q hq
    by_contra hc
    rw [(h.untaken q (by omega)).1] at hq; cases hq
  have hver_le : ∀ n, s.ver n ≤ r := by
    intro n; by_cases hv : s.ver n = 0
    · omega
    · have := (h.ver n hv).1; omega
  have hnext : (read s k).next = r + 1 := by simp [read, ← hr]
  have hrelmono : ∀ q, q ≠ r → s.released q = true → (read s k).released q = true := by
    intro q hq hrel; rw [hrelne q hq]; exact hrel
  have hrel_r_false : registers = true → (read s k).released r = false := by
    intro hreg
    rw [hrelr]
    cases hdd : defer
    · rcases hnotdefer hdd with hp | hi
      · have : k.afterPrimary = true := by simp [hregisters, hp] at hreg; exact hreg
        simp [hreg, this]
      · have := hinl_incr hi; subst this; simp [hreg, Kind.afterPrimary]
    · simp [hreg]
  have hnewframe : ∀ n f, f ∈ (read s k).queue n → f ∉ s.queue n → defer = false ∧
      firstLegs s k n = true ∧
      f = ⟨r, k.isWrite, decide (some (owners s.view s.displaced).1 = some n), false⟩ := by
    intro n f hf hold
    rcases (hqueue n f).1 hf with h' | h'
    · exact absurd h' hold
    · exact h'
  have hap_primary : ∀ n (f : Frame), k.afterPrimary = true → firstLegs s k n = true →
      f = ⟨r, k.isWrite, decide (some (owners s.view s.displaced).1 = some n), false⟩ →
      f.primary = true := by
    intro n f hap hn hf
    rw [hf, firstLegs_primary_only hap hn]
    simp
  have hfutr : ∀ q n, Future (read s k) q n → q ≠ r → Future s q n := by
    intro q n hf hqr
    obtain ⟨hw, hcl⟩ := hf
    rw [hkindne q hqr] at hw
    refine ⟨hw, ?_⟩
    rcases hcl with hcl | ⟨hsp, hkd⟩ | ⟨hsp, hkd, hn⟩ | ⟨href, hg, hs, hn⟩
    · exact Or.inl (by rw [← hstne q hqr]; exact hcl)
    · exact Or.inr (Or.inl ⟨by rw [← hstne q hqr]; exact hsp, by rw [← hkindne q hqr]; exact hkd⟩)
    · refine Or.inr (Or.inr (Or.inl ⟨by rw [← hstne q hqr]; exact hsp,
        by rw [← hkindne q hqr]; exact hkd, ?_⟩))
      rw [hn]; simp [replicaOf, hdviewne q hqr]; rfl
    · refine Or.inr (Or.inr (Or.inr ⟨href, by rw [← hgatene q hqr]; exact hg, ?_, hn⟩))
      cases hsq : s.sup q
      · rfl
      · rw [hsupmono q hsq] at hs; cases hs
  have hnofut : ∀ q n, q < r → defer = false → firstLegs s k n = true → k.isWrite = true →
      ¬ Future (read s k) q n := by
    intro q n hqr hdd hn hw hf
    have hqne : q ≠ r := by omega
    obtain ⟨hqw, hcl⟩ := hf
    rcases hcl with hcl | ⟨hsp, hkd⟩ | ⟨hsp, hkd, hrep⟩ | ⟨_, hg, hs, _⟩
    · rw [hstne q hqne] at hcl
      obtain ⟨hp, _⟩ := hunrel_pend q (h.deferredHeld q hcl)
      rcases hnotdefer hdd with hpn | hi
      · rw [hpn] at hp; cases hp
      · have hil := hinl_pend hi s.latest hp
        have := (h.inlineKind q (h.inlineChain q (h.deferredHeld q hcl) hil)).2.1
        exact this hcl
    · rw [hstne q hqne] at hsp; rw [hkindne q hqne] at hkd
      have hapq : (s.kind q).afterPrimary = true := by rcases hkd with h' | h' <;> rw [h'] <;> rfl
      have hu := h.resultHeld q hapq (by rcases hsp with h' | h' <;> simp [h'])
      obtain ⟨hp, _⟩ := hunrel_pend q hu
      rcases hnotdefer hdd with hpn | hi
      · rw [hpn] at hp; cases hp
      · have hil := hinl_pend hi s.latest hp
        have := (h.inlineKind q (h.inlineChain q hu hil)).1
        rcases hkd with h' | h' <;> rw [h'] at this <;> cases this
    · rw [hstne q hqne] at hsp; rw [hkindne q hqne] at hkd
      have hu := h.resultHeld q (by rw [hkd]; rfl) (by rcases hsp with h' | h' <;> simp [h'])
      obtain ⟨hp, _⟩ := hunrel_pend q hu
      rcases hnotdefer hdd with hpn | hi
      · rw [hpn] at hp; cases hp
      · have hkinc := hinl_incr hi
        subst hkinc
        have hnprim := firstLegs_primary_only (by rfl) hn
        have : replicaOf (read s .incr) q = (owners (s.dview q) s.displaced).2 := by
          simp [replicaOf, hdviewne q hqne]; rfl
        rw [this, hnprim] at hrep
        exact replica_ne_primary (h.dviewNew q) h.viewNew hrep.symm
    · rw [hgatene q hqne] at hg
      rw [hsup q] at hs
      simp [hw, hg] at hs
  exact {
    taken := fun q => by
      rw [hnext]
      by_cases hqr : q = r
      · subst hqr; rw [hkindr]; exact ⟨fun _ => ⟨hr1, by omega⟩, fun _ => hk⟩
      · rw [hkindne q hqr, h.taken q]; omega
    untaken := fun q hq => by
      rw [hnext] at hq
      have hqr : q ≠ r := by rintro rfl; omega
      have := h.untaken q (by omega)
      refine ⟨by rw [hrelne q hqr]; exact this.1, by rw [hstne q hqr]; exact this.2.1,
        by rw [hinlinene q hqr]; exact this.2.2.1, by rw [hgatene q hqr]; exact this.2.2.2.1,
        this.2.2.2.2.1, by rw [hdviewne q hqr]; exact this.2.2.2.2.2⟩
    latest := by have := h.latest; rw [hlatest, hnext]; split <;> omega
    frames := fun n f hf => by
      rw [hnext]
      rcases (hqueue n f).1 hf with hold | ⟨_, _, rfl⟩
      · have := h.frames n f hold
        rw [hkindne _ (hframe_lt n f hold)]
        exact ⟨this.1, by omega, this.2.2⟩
      · rw [hkindr]; exact ⟨hr1, Nat.lt_succ_self r, rfl⟩
    ver := fun n hv => by
      change s.ver n ≠ 0 at hv
      change s.ver n < _ ∧ ((read s k).kind (s.ver n)).isWrite = true
      rw [hnext]
      have := h.ver n hv
      have hne : s.ver n ≠ r := by omega
      exact ⟨by omega, by rw [hkindne _ hne]; exact this.2⟩
    viewNew := h.viewNew
    dviewNew := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; rw [hdviewr] at hq; exact hq
      · rw [hdviewne q hqr] at hq; exact h.dviewNew q hq
    downward := fun q q2 hq hqq2 hq2 hrel2 => by
      rw [hnext] at hq2
      have hqr : q ≠ r := by omega
      by_cases hq2r : q2 = r
      · subst hq2r
        rw [hrelr] at hrel2
        exact hrelmono q hqr (hpendnone (hreleased_r hrel2) q)
      · rw [hrelne q2 hq2r] at hrel2
        exact hrelmono q hqr (h.downward q q2 hq hqq2 (by omega) hrel2)
    chain := fun q hq => by
      by_cases hqr : q = r
      · subst hqr
        have hreg : registers = true := by
          by_contra hreg
          simp only [Bool.not_eq_true] at hreg
          rw [hrelr] at hq; simp [hreg] at hq
        rw [hlatest]; simp only [hreg, ↓reduceIte]
        exact ⟨by omega, Nat.le_refl _, hq⟩
      · rw [hrelne q hqr] at hq
        obtain ⟨hp, hql⟩ := hunrel_pend q hq
        have hreg : registers = true := by simp [hregisters, hp]
        rw [hlatest]; simp only [hreg, ↓reduceIte]
        exact ⟨by omega, by have := hreq_lt q hq; omega, hrel_r_false hreg⟩
    inlineChain := fun q hq hl => by
      rw [hlatest] at hl
      split at hl
      · rename_i hreg
        rw [hinliner] at hl
        by_cases hqr : q = r
        · subst hqr; rw [hinliner]; exact hl
        · rw [hrelne q hqr] at hq
          rw [hinlinene q hqr]
          obtain ⟨hp, _⟩ := hunrel_pend q hq
          exact h.inlineChain q hq (hinl_pend hl s.latest hp)
      · rename_i hreg
        have hqr : q ≠ r := by
          rintro rfl
          rw [hrelr] at hq
          simp only [Bool.not_eq_true] at hreg
          simp [hreg] at hq
        rw [hrelne q hqr] at hq
        have hlr : s.latest ≠ r := by have := h.latest; omega
        rw [hinlinene _ hlr] at hl
        rw [hinlinene q hqr]
        exact h.inlineChain q hq hl
    inlineKind := fun q hq => by
      by_cases hqr : q = r
      · subst hqr
        rw [hinliner] at hq
        have hkinc := hinl_incr hq
        have hdd : defer = false := by simp [hdefer, hq]
        rw [hkindr, hstr]
        simp [hdd, hkinc]
      · rw [hinlinene q hqr] at hq
        rw [hkindne q hqr, hstne q hqr]
        exact h.inlineKind q hq
    deferredHeld := fun q hq => by
      by_cases hqr : q = r
      · subst hqr
        rw [hstr] at hq
        have hdd : defer = true := by by_contra hc; simp [hc] at hq
        exact hrel_r_false (hregdefer hdd)
      · rw [hstne q hqr] at hq; rw [hrelne q hqr]; exact h.deferredHeld q hq
    resultHeld := fun q hap hq => by
      by_cases hqr : q = r
      · subst hqr
        rw [hkindr] at hap
        exact hrel_r_false (by simp [hregisters, hap])
      · rw [hkindne q hqr] at hap; rw [hstne q hqr] at hq; rw [hrelne q hqr]
        exact h.resultHeld q hap hq
    waitsCover := fun q2 q hq2 hq hqq2 => by
      by_cases hq2r : q2 = r
      · subst hq2r
        rw [hstr] at hq2
        have hdd : defer = true := by by_contra hc; simp [hc] at hq2
        have hqr : q ≠ r := by omega
        rw [hwaitsr, hrelne q hqr]
        simp only [hdd, ↓reduceIte]
        cases hrq : s.released q
        · obtain ⟨hp, hql⟩ := hunrel_pend q hrq
          exact Or.inr ⟨s.latest, hp, hql⟩
        · exact Or.inl rfl
      · rw [hstne q2 hq2r] at hq2
        have hq2lt := (taken_of_st h (by rw [hq2]; simp)).2
        have hqr : q ≠ r := by omega
        rw [hwaitsne q2 hq2r, hrelne q hqr]
        exact h.waitsCover q2 q hq2 hq hqq2
    afterCover := fun q2 q hq2 hq hqq2 => by
      by_cases hq2r : q2 = r
      · subst hq2r
        rw [hinliner] at hq2
        have hqr : q ≠ r := by omega
        rw [hafterr, hrelne q hqr]
        simp only [hq2, ↓reduceIte]
        cases hrq : s.released q
        · obtain ⟨hp, hql⟩ := hunrel_pend q hrq
          exact Or.inr ⟨s.latest, hp, hql⟩
        · exact Or.inl rfl
      · rw [hinlinene q2 hq2r] at hq2
        have hq2lt := (taken_of_st h (h.inlineKind q2 hq2).2.2).2
        have hqr : q ≠ r := by omega
        rw [hafterne q2 hq2r, hrelne q hqr]
        exact h.afterCover q2 q hq2 hq hqq2
    waitsLt := fun q2 w hw => by
      by_cases hq2r : q2 = r
      · subst hq2r
        rw [hwaitsr] at hw
        split at hw
        · obtain ⟨hwl, _⟩ := hpendsome w hw
          have := h.latest; omega
        · cases hw
      · rw [hwaitsne q2 hq2r] at hw; exact h.waitsLt q2 w hw
    afterLt := fun q2 w hw => by
      by_cases hq2r : q2 = r
      · subst hq2r
        rw [hafterr] at hw
        split at hw
        · obtain ⟨hwl, _⟩ := hpendsome w hw
          have := h.latest; omega
        · cases hw
      · rw [hafterne q2 hq2r] at hw; exact h.afterLt q2 w hw
    dispatchedAfter := fun q2 q hd hn hi hq hqq2 => by
      by_cases hq2r : q2 = r
      · subst hq2r
        rw [hinliner] at hi
        rw [hstr] at hd
        have hdd : defer = false := by by_contra hc; simp at hc; simp [hc] at hd
        rcases hnotdefer hdd with hp | hil
        · exact hrelmono q (by omega) (hpendnone hp q)
        · rw [hil] at hi; cases hi
      · rw [hstne q2 hq2r] at hd hn
        rw [hinlinene q2 hq2r] at hi
        have hq2lt := (taken_of_st h hn).2
        exact hrelmono q (by omega) (h.dispatchedAfter q2 q hd hn hi hq hqq2)
    framesReleased := fun n f hf hcond => by
      rcases (hqueue n f).1 hf with hold | ⟨hdd, hn, hfr⟩
      · rw [hrelne _ (hframe_lt n f hold)]
        rw [hkindne _ (hframe_lt n f hold)] at hcond
        exact h.framesReleased n f hold hcond
      · rw [hfr]
        cases hap : k.afterPrimary
        · rw [hrelr]
          rcases hnotdefer hdd with hp | hil
          · simp [hregisters, hp, hap]
          · have := hinl_incr hil; subst this; simp [Kind.afterPrimary] at hap
        · exfalso
          have hprim := hap_primary n f hap hn hfr
          rw [hfr] at hcond
          rcases hcond with hc | hc | hc
          · rw [hfr] at hprim; simp at hprim hc; exact hc hprim
          · cases hc
          · change ((read s k).kind r).afterPrimary = false at hc
            rw [hkindr, hap] at hc; cases hc
    refusedReleased := fun q hq => by
      have hqr : q ≠ r := by rintro rfl; change s.refused r = true at hq; rw [hun.2.2.2.2.1] at hq; cases hq
      rw [hrelne q hqr]; exact h.refusedReleased q hq
    refusedWrite := fun q hq => by
      have hqr : q ≠ r := by rintro rfl; change s.refused r = true at hq; rw [hun.2.2.2.2.1] at hq; cases hq
      rw [hkindne q hqr]; exact h.refusedWrite q hq
    noRefusalYet := h.noRefusalYet
    gateOpen := fun q hap hp => by
      by_cases hqr : q = r
      · subst hqr
        rw [hkindr] at hap
        rw [hgater]
        exact ⟨by simp [hap], hun.2.2.2.2.1⟩
      · rw [hkindne q hqr] at hap
        have hp' : Pending s q := by unfold Pending at hp ⊢; rw [hstne q hqr] at hp; exact hp
        rw [hgatene q hqr]
        exact h.gateOpen q hap hp'
    noResultFrameYet := fun q n f hf hreq hap hp hprim hrt => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hn, hfr⟩
      · have hqr : q ≠ r := by rw [← hreq]; exact hframe_lt n f hold
        rw [hkindne q hqr] at hap
        have hp' : Pending s q := by unfold Pending at hp ⊢; rw [hstne q hqr] at hp; exact hp
        exact h.noResultFrameYet q n f hold hreq hap hp' hprim hrt
      · have hqr : q = r := by rw [← hreq, hfr]
        subst hqr
        rw [hkindr] at hap
        rw [hap_primary n f hap hn hfr] at hprim; cases hprim
    resultFrameOnce := fun q n hnA hap => by
      by_cases hqr : q = r
      · subst hqr
        rw [hkindr] at hap
        have hnil : ∀ (l : List Frame), (∀ f ∈ l, f.req ≠ r ∨ f.primary = true) →
            (l.filter fun f => decide (f.req = r ∧ f.primary = false ∧ f.retry = false)) = [] := by
          intro l hl
          rw [List.filter_eq_nil_iff]
          intro f hf hc
          simp only [decide_eq_true_eq] at hc
          rcases hl f hf with h' | h'
          · exact h' hc.1
          · rw [hc.2.1] at h'; cases h'
        rw [hnil]
        · simp
        · intro f hf
          rcases (hqueue n f).1 hf with hold | ⟨_, hn, hfr⟩
          · exact Or.inl (hframe_lt n f hold)
          · exact Or.inr (hap_primary n f hap hn hfr)
      · rw [hkindne q hqr] at hap
        have := h.resultFrameOnce q n hnA hap
        show (List.filter _ ((read s k).queue n)).length ≤ 1
        simp only [read, ← hr, ← hpend, ← hinl, ← hdefer]
        cases hdd : defer
        · simp only [Bool.false_eq_true, ↓reduceIte]
          rw [filter_enqueue_of_not]
          · exact this
          · intro _; simp [Ne.symm hqr]
        · simpa using this
    resultFramePending := fun q n f hf hreq hap hd hprim hrt => by
      rcases (hqueue n f).1 hf with hold | ⟨_, hn, hfr⟩
      · have hqr : q ≠ r := by rw [← hreq]; exact hframe_lt n f hold
        rw [hkindne q hqr] at hap
        rw [hgatene q hqr, hrefusedne q hqr]
        exact h.resultFramePending q n f hold hreq hap hd hprim hrt
      · have hqr : q = r := by rw [← hreq, hfr]
        subst hqr
        rw [hkindr] at hap
        rw [hap_primary n f hap hn hfr] at hprim; cases hprim
    gated := fun q hq hg => by
      have hqr : q ≠ r := by rintro rfl; change s.refused r = true at hq; rw [hun.2.2.2.2.1] at hq; cases hq
      rw [hgatene q hqr] at hg ⊢
      exact h.gated q hq hg
    sup := fun q q2 hg hqq2 hq2 hw2 => by
      rw [hnext] at hq2
      have hqr : q ≠ r := by omega
      rw [hgatene q hqr] at hg
      by_cases hq2r : q2 = r
      · subst hq2r
        rw [hkindr] at hw2
        rw [hsup q]; simp [hw2, hg]
      · rw [hkindne q2 hq2r] at hw2
        exact hsupmono q (h.sup q q2 hg hqq2 (by omega) hw2)
    stKind := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; rw [hstr] at hq; split at hq <;> simp at hq
      · rw [hstne q hqr] at hq; rw [hkindne q hqr]; exact h.stKind q hq
    rerunDisplaced := fun q hq => by
      by_cases hqr : q = r
      · subst hqr; rw [hstr] at hq; split at hq <;> simp at hq
      · rw [hstne q hqr] at hq; exact h.rerunDisplaced q hq
    gateKind := fun q => by
      by_cases hqr : q = r
      · subst hqr; rw [hgater, hkindr]; cases k.afterPrimary <;> simp
      · rw [hgatene q hqr, hkindne q hqr]; exact h.gateKind q
    noFollowUpYet := fun hd q => by
      by_cases hqr : q = r
      · subst hqr; rw [hgater]; split <;> simp
      · rw [hgatene q hqr]; exact h.noFollowUpYet hd q
    primaryFrameAt := fun n f hf hp hrt hap => by
      rcases (hqueue n f).1 hf with hold | ⟨hdd, hn, hfr⟩
      · have hne := hframe_lt n f hold
        rw [hkindne _ hne] at hap
        have := h.primaryFrameAt n f hold hp hrt hap
        exact ⟨by rw [hdviewne _ hne]; exact this.1, by rw [hstne _ hne]; exact this.2⟩
      · rw [hfr] at hap ⊢
        change ((read s k).kind r).afterPrimary = true at hap
        rw [hkindr] at hap
        refine ⟨?_, ?_⟩
        · show n = (owners ((read s k).dview r) s.displaced).1
          rw [hdviewr]; exact firstLegs_primary_only hap hn
        · show (read s k).st r = .sent
          rw [hstr]; simp [hdd]
    primaryFrameOnce := fun q n hap => by
      show (List.filter _ ((read s k).queue n)).length ≤ 1
      by_cases hqr : q = r
      · subst hqr
        have hnone : (s.queue n).filter
            (fun f => decide (f.req = r ∧ f.primary = true ∧ f.retry = false)) = [] := by
          rw [List.filter_eq_nil_iff]
          intro f hf hc
          simp only [decide_eq_true_eq] at hc
          exact hframe_lt n f hf hc.1
        simp only [read, ← hr, ← hpend, ← hinl, ← hdefer]
        cases hdd : defer
        · simp only [Bool.false_eq_true, ↓reduceIte]
          unfold enqueue
          split
          · rw [List.filter_append, hnone, List.nil_append]
            exact Nat.le_trans (List.length_filter_le _ _) (by simp)
          · rw [hnone]; simp
        · simp only [↓reduceIte]; rw [hnone]; simp
      · rw [hkindne q hqr] at hap
        have := h.primaryFrameOnce q n hap
        simp only [read, ← hr, ← hpend, ← hinl, ← hdefer]
        cases hdd : defer
        · simp only [Bool.false_eq_true, ↓reduceIte]
          rw [filter_enqueue_of_not]
          · exact this
          · intro _; simp [Ne.symm hqr]
        · simpa using this
    future := fun q n hf => by
      by_cases hqr : q = r
      · subst hqr
        refine ⟨fun f hf' _ => ?_, fun _ => hver_le n⟩
        rcases (hqueue n f).1 hf' with hold | ⟨_, _, rfl⟩
        · have := (h.frames n f hold).2.1; omega
        · exact Nat.le_refl _
      · obtain ⟨hq1, hq2⟩ := h.future q n (hfutr q n hf hqr)
        refine ⟨fun f hf' hnr => ?_, hq2⟩
        rcases (hqueue n f).1 hf' with hold | ⟨hdd, hn, hfr⟩
        · exact hq1 f hold hnr
        · exfalso
          have hw : k.isWrite = true := by rw [hfr] at hnr; exact hnr.1
          have hqlt : q < r := by
            have := hf.1
            rw [hkindne q hqr] at this
            have := (h.taken q).1 (by intro hc; rw [hc] at this; cases this)
            omega
          exact hnofut q n hqlt hdd hn hw hf
    sorted := fun n => by
      simp only [read, ← hr, ← hpend, ← hinl, ← hdefer]
      cases hdd : defer
      · simp only [Bool.false_eq_true, ↓reduceIte]
        exact enqueue_pairwise (h.sorted n) (fun _ f hf _ _ _ => by
          have := (h.frames n f hf).2.1; omega)
      · exact h.sorted n
    held := fun n hv f hf hnr => by
      rcases (hqueue n f).1 hf with hold | ⟨_, _, rfl⟩
      · exact h.held n hv f hold hnr
      · exact hver_le n
    inOrder := h.inOrder }

theorem update_self {α β : Type} [DecidableEq α] (f : α → β) (a : α) : update f a (f a) = f := by
  funext x; unfold update; split <;> simp_all

theorem apply_undisplaced {s : State} {n : Node} {f : Frame} {rest : List Frame}
    (hd : s.displaced.node ≠ some n) : apply s n f rest = appliedAt s n f rest := by
  unfold apply appliedAt
  cases hw : f.write <;> simp [hd]

theorem apply_refusedPrimary {s : State} {n : Node} {f : Frame} {rest : List Frame}
    (hd : s.displaced.node = some n) (hc : (f.primary && !f.retry && (s.kind f.req).afterPrimary) = true) :
    apply s n f rest = refusedPrimary s n f rest := by
  unfold apply refusedPrimary
  simp [hd, hc]

theorem apply_refusedRetried {s : State} {n : Node} {f : Frame} {rest : List Frame}
    (hd : s.displaced.node = some n)
    (hc : (f.primary && !f.retry && (s.kind f.req).afterPrimary) = false)
    (hc2 : (f.primary && !f.retry) = true) :
    apply s n f rest = refusedRetried s n f rest := by
  have hap : (s.kind f.req).afterPrimary = false := by simpa [hc2] using hc
  unfold apply refusedRetried againNodes
  simp [hd, hc2, hap]

theorem apply_refusedLeg {s : State} {n : Node} {f : Frame} {rest : List Frame}
    (hd : s.displaced.node = some n) (hc2 : (f.primary && !f.retry) = false) :
    apply s n f rest = refusedLeg s n f rest := by
  unfold apply refusedLeg
  simp [hd, hc2]

theorem inv_apply {s : State} (h : Invariant s) {n : Node} {f : Frame} {rest : List Frame}
    (hq : s.queue n = f :: rest) : Invariant (apply s n f rest) := by
  by_cases hd : s.displaced.node = some n
  · cases hc : (f.primary && !f.retry && (s.kind f.req).afterPrimary)
    · cases hc2 : (f.primary && !f.retry)
      · rw [apply_refusedLeg hd hc2]
        refine inv_refusedLeg h hq hd ?_
        cases hp : f.primary <;> cases hr : f.retry <;> simp_all
      · rw [apply_refusedRetried hd hc hc2]
        refine inv_refusedRetried h hq hd ?_
        simp_all
    · rw [apply_refusedPrimary hd hc]
      simp only [Bool.and_eq_true, Bool.not_eq_eq_eq_not, Bool.not_true] at hc
      exact inv_refusedPrimary h hq hd hc.1.1 hc.1.2 hc.2
  · rw [apply_undisplaced hd]
    exact inv_applied h hq

theorem reachable_invariant {s : State} (hs : Reachable displaceable drainable s) :
    Invariant s := by
  induction hs with
  | init => exact inv_init
  | @step s t a _ hstep ih =>
    cases a with
    | read k =>
      simp only [step] at hstep
      split at hstep
      · rename_i hc
        cases hstep
        exact inv_read ih (by simp at hc; exact hc.1)
      · cases hstep
    | dispatch r =>
      simp only [step] at hstep
      split at hstep
      · rename_i hc
        cases hstep
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hc
        exact inv_dispatch ih hc.1 hc.2
      · cases hstep
    | apply n =>
      simp only [step] at hstep
      split at hstep
      · cases hstep
      · rename_i f rest hq
        cases hstep
        exact inv_apply ih hq
    | result r =>
      simp only [step] at hstep
      split at hstep
      · rename_i hc
        cases hstep
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hc
        exact inv_result ih hc.1 hc.2
      · cases hstep
    | rerun r =>
      simp only [step] at hstep
      split at hstep
      · rename_i hc
        cases hstep
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hc
        exact inv_rerun ih hc.1 hc.2
      · cases hstep
    | followUp r =>
      simp only [step] at hstep
      split at hstep
      · rename_i hrf
        split at hstep
        · rename_i hg
          cases hstep
          have := inv_followUp ih hrf (extra := if s.sup r then [] else [⟨r, true, false, false⟩])
            (closes := true) (by simp [hg]) (by
              intro f hf
              cases hs : s.sup r <;> simp [hs] at hf
              subst hf; exact ⟨rfl, fun _ => ⟨hg, rfl⟩⟩)
          unfold followedUp at this
          cases hs : s.sup r
          · simpa [hs] using this
          · simpa [hs, update_self] using this
        · rename_i hg
          cases hstep
          have := inv_followUp ih hrf (extra := [⟨r, true, false, true⟩]) (closes := false)
            (by simp at hg; simp [hg]) (by
              intro f hf
              simp at hf
              subst hf; exact ⟨rfl, fun h' => by cases h'⟩)
          unfold followedUp at this
          simpa using this
      · cases hstep
    | displace d =>
      simp only [step] at hstep
      split at hstep
      · rename_i hc
        cases hstep
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hc
        exact inv_displace ih hc.1.1 hc.2
      · cases hstep
    | refresh =>
      simp only [step] at hstep
      split at hstep
      · rename_i hc
        cases hstep
        simp only [Bool.and_eq_true, decide_eq_true_eq] at hc
        exact inv_refresh ih hc.1
      · cases hstep
    | reply r =>
      simp only [step] at hstep
      split at hstep
      · cases hstep; exact inv_reply ih r
      · cases hstep
    | drain =>
      simp only [step] at hstep
      split at hstep
      · cases hstep; exact inv_drain ih
      · cases hstep
    | close =>
      simp only [step] at hstep
      split at hstep
      · cases hstep; exact inv_close ih
      · cases hstep
    | cut =>
      simp only [step] at hstep
      split at hstep
      · cases hstep; exact inv_cut ih
      · cases hstep

theorem in_order {s : State} (hs : Reachable displaceable drainable s) :
    s.overtaken = true → s.late = true :=
  (reachable_invariant displaceable drainable hs).inOrder

theorem next_apply_in_order {s : State} (hs : Reachable displaceable drainable s) {n : Node}
    {f : Frame} {rest : List Frame} (hq : s.queue n = f :: rest) (hw : f.write = true)
    (hrt : f.retry = false) (hv : s.vretry n = false) : s.ver n ≤ f.req :=
  (reachable_invariant displaceable drainable hs).held n hv f (by rw [hq]; exact List.mem_cons_self)
    ⟨hw, hrt⟩

end Nanocached.ProxyOrder

end
