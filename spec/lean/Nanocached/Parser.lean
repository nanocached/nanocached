module

public import Mathlib.Data.List.Basic

@[expose] public section

namespace Nanocached.Parser

def lf : UInt8 := 10

def firstLf (bytes : List UInt8) : Option Nat := bytes.findIdx? (· = lf)

inductive Header where
  | fixed (bodyLen : Nat)
  | multi (keys bodyLen : Nat)
  | roster (fieldsLen count : Nat)
  | invalid

inductive Entry where
  | incomplete
  | ends (at_ : Nat)
  | invalid

inductive Outcome where
  | incomplete
  | chargeRequired (keys frameLen : Nat)
  | parsed (frameLen : Nat)
  | error
  deriving DecidableEq

structure Progress where
  headerEnd : Nat := 0
  joinedCount : Nat := 0
  cursor : Nat := 0
  entriesDone : Nat := 0
  lineEnd : Option Nat := none
  lineScannedTo : Nat := 0
  frameEnd : Option Nat := none
  frameKeys : Nat := 0

variable (header : List UInt8 → Header) (entry : List UInt8 → Nat → Entry)

def scanEntries (buf : List UInt8) : Nat → Nat → Entry
  | at_, 0 => .ends at_
  | at_, n + 1 =>
    match entry buf at_ with
    | .ends next => scanEntries buf next n
    | .incomplete => .incomplete
    | .invalid => .invalid

def oneShot (buf : List UInt8) (charged : Bool) : Outcome :=
  match firstLf buf with
  | none => .incomplete
  | some h =>
    match header (buf.take h) with
    | .invalid => .error
    | .fixed n => if buf.length < h + 1 + n then .incomplete else .parsed (h + 1 + n)
    | .multi k n =>
      if buf.length < h + 1 + n then .incomplete
      else if charged then .parsed (h + 1 + n) else .chargeRequired k (h + 1 + n)
    | .roster f c =>
      if buf.length < h + 1 + f then .incomplete
      else
        match scanEntries entry buf (h + 1 + f) c with
        | .ends e => .parsed e
        | .incomplete => .incomplete
        | .invalid => .error

def scanHeaderLine (p : Progress) (buf : List UInt8) : Option Nat × Progress :=
  let start := min p.lineScannedTo buf.length
  match firstLf (buf.drop start) with
  | some relative => (some (start + relative), { p with lineEnd := some (start + relative) })
  | none => (none, { p with lineScannedTo := buf.length })

def findHeaderLineEnd (p : Progress) (buf : List UInt8) : Option Nat × Progress :=
  match p.lineEnd with
  | some e => if e < buf.length then (some e, p) else scanHeaderLine p buf
  | none => scanHeaderLine p buf

def scanRoster (buf : List UInt8) (count : Nat) (p : Progress) : Nat → Outcome × Progress
  | 0 => (.parsed p.cursor, p)
  | fuel + 1 =>
    if p.entriesDone < count then
      match entry buf p.cursor with
      | .ends next =>
        scanRoster buf count { p with cursor := next, entriesDone := p.entriesDone + 1 } fuel
      | .incomplete => (.incomplete, p)
      | .invalid => (.error, p)
    else (.parsed p.cursor, p)

def parseWithMode (p : Progress) (buf : List UInt8) (charged : Bool) : Outcome × Progress :=
  match findHeaderLineEnd p buf with
  | (none, p) => (.incomplete, p)
  | (some h, p) =>
    match header (buf.take h) with
    | .invalid => (.error, p)
    | .fixed n => (if buf.length < h + 1 + n then .incomplete else .parsed (h + 1 + n), p)
    | .multi k n =>
      let gate (frameEnd keys : Nat) : Option Outcome :=
        if buf.length < frameEnd then some .incomplete
        else if charged then none else some (.chargeRequired keys frameEnd)
      let fresh : Outcome × Progress :=
        let p := { p with frameEnd := some (h + 1 + n), frameKeys := k }
        match gate (h + 1 + n) k with
        | some outcome => (outcome, p)
        | none => (.parsed (h + 1 + n), p)
      match p.frameEnd with
      | some frameEnd =>
        match gate frameEnd p.frameKeys with
        | some outcome => (outcome, p)
        | none => fresh
      | none => fresh
    | .roster f c =>
      let start := h + 1 + f
      if buf.length < start then (.incomplete, p)
      else
        let resumable := p.headerEnd = h ∧ p.joinedCount = c ∧ start ≤ p.cursor ∧
          p.entriesDone ≤ c ∧ p.cursor ≤ buf.length
        let p : Progress :=
          { headerEnd := h, joinedCount := c,
            cursor := if resumable then p.cursor else start,
            entriesDone := if resumable then p.entriesDone else 0,
            lineEnd := some h, lineScannedTo := p.lineScannedTo,
            frameEnd := none, frameKeys := 0 }
        scanRoster entry buf c p (c - p.entriesDone)

def parseResumable (p : Progress) (buf : List UInt8) (charged : Bool) : Outcome × Progress :=
  let (outcome, p) := parseWithMode header entry p buf charged
  match outcome with
  | .incomplete | .chargeRequired _ _ => (outcome, p)
  | _ => (outcome, {})

theorem firstLf_split {buf : List UInt8} {n : Nat} (hn : n ≤ buf.length)
    (hnone : firstLf (buf.take n) = none) :
    firstLf buf = (firstLf (buf.drop n)).map (· + n) := by
  conv_lhs => rw [← List.take_append_drop n buf]
  unfold firstLf at *
  rw [List.findIdx?_append, hnone, List.length_take, Nat.min_eq_left hn]
  simp

theorem firstLf_append {buf more : List UInt8} {h : Nat} (hh : firstLf buf = some h) :
    firstLf (buf ++ more) = some h := by
  unfold firstLf at *
  rw [List.findIdx?_append, hh]
  rfl

theorem firstLf_lt {buf : List UInt8} {h : Nat} (hh : firstLf buf = some h) : h < buf.length :=
  (List.findIdx?_eq_some_iff_findIdx_eq.1 hh).1

theorem firstLf_take_of_le {buf : List UInt8} {h k : Nat} (hh : firstLf buf = some h)
    (hk : k ≤ h) : firstLf (buf.take k) = none := by
  unfold firstLf at *
  rw [List.findIdx?_take, hh]
  simp [Option.guard, Nat.not_lt.2 hk]

theorem take_append_of_le {buf more : List UInt8} {n : Nat} (hn : n ≤ buf.length) :
    (buf ++ more).take n = buf.take n :=
  List.take_append_of_le_length hn

def EntryStable : Prop :=
  ∀ buf more at_ next, entry buf at_ = .ends next → entry (buf ++ more) at_ = .ends next

theorem scanEntries_append (hstable : EntryStable entry) {buf more : List UInt8} :
    ∀ {at_ n e}, scanEntries entry buf at_ n = .ends e →
      scanEntries entry (buf ++ more) at_ n = .ends e
  | at_, 0, e, h => h
  | at_, n + 1, e, h => by
    unfold scanEntries at h ⊢
    cases hentry : entry buf at_ with
    | ends next =>
      rw [hentry] at h
      rw [hstable buf more at_ next hentry]
      exact scanEntries_append hstable h
    | incomplete => rw [hentry] at h; cases h
    | invalid => rw [hentry] at h; cases h

theorem scanEntries_add {buf : List UInt8} :
    ∀ {at_ d x} (k : Nat), scanEntries entry buf at_ d = .ends x →
      scanEntries entry buf at_ (d + k) = scanEntries entry buf x k
  | at_, 0, x, k, h => by
    simp only [scanEntries] at h
    cases h
    simp
  | at_, d + 1, x, k, h => by
    rw [show d + 1 + k = (d + k) + 1 by omega]
    conv_lhs => unfold scanEntries
    unfold scanEntries at h
    cases hentry : entry buf at_ with
    | ends next => simp only [hentry] at h ⊢; exact scanEntries_add k h
    | incomplete => simp [hentry] at h
    | invalid => simp [hentry] at h

structure Inv (p : Progress) (buf : List UInt8) : Prop where
  lineEnd : ∀ e, p.lineEnd = some e → firstLf buf = some e
  scannedLe : p.lineScannedTo ≤ buf.length
  scannedNoLf : firstLf (buf.take p.lineScannedTo) = none
  frame : ∀ fe, p.frameEnd = some fe →
    ∃ h n, p.lineEnd = some h ∧ header (buf.take h) = .multi p.frameKeys n ∧ fe = h + 1 + n
  rosterLine : p.headerEnd + 1 ≤ p.cursor → p.lineEnd = some p.headerEnd
  roster : ∀ f, header (buf.take p.headerEnd) = .roster f p.joinedCount →
    p.headerEnd + 1 + f ≤ p.cursor → p.entriesDone ≤ p.joinedCount →
    scanEntries entry buf (p.headerEnd + 1 + f) p.entriesDone = .ends p.cursor

theorem inv_default (buf : List UInt8) : Inv header entry {} buf where
  lineEnd := by intro e h; cases h
  scannedLe := Nat.zero_le _
  scannedNoLf := by simp [firstLf]
  frame := by intro fe h; cases h
  rosterLine := by intro h; simp at h
  roster := by intro f _ h; simp at h

theorem Inv.append (hstable : EntryStable entry) {p : Progress} {buf : List UInt8}
    (hinv : Inv header entry p buf) (more : List UInt8) : Inv header entry p (buf ++ more) where
  lineEnd e he := firstLf_append (hinv.lineEnd e he)
  scannedLe := by simp only [List.length_append]; have := hinv.scannedLe; omega
  scannedNoLf := by rw [take_append_of_le hinv.scannedLe]; exact hinv.scannedNoLf
  frame fe hfe := by
    obtain ⟨h, n, hline, hheader, hfe⟩ := hinv.frame fe hfe
    have hlt := firstLf_lt (hinv.lineEnd h hline)
    refine ⟨h, n, hline, ?_, hfe⟩
    rw [take_append_of_le (Nat.le_of_lt hlt)]; exact hheader
  rosterLine := hinv.rosterLine
  roster f hheader hcursor hdone := by
    have hline := hinv.rosterLine (by omega)
    have hlt := firstLf_lt (hinv.lineEnd _ hline)
    rw [take_append_of_le (Nat.le_of_lt hlt)] at hheader
    exact scanEntries_append entry hstable (hinv.roster f hheader hcursor hdone)

structure LineFound (p q : Progress) (buf : List UInt8) (result : Option Nat) : Prop where
  found : result = firstLf buf
  lineEnd : ∀ h, result = some h → q.lineEnd = some h
  headerEnd : q.headerEnd = p.headerEnd
  joinedCount : q.joinedCount = p.joinedCount
  cursor : q.cursor = p.cursor
  entriesDone : q.entriesDone = p.entriesDone
  frameEnd : q.frameEnd = p.frameEnd
  frameKeys : q.frameKeys = p.frameKeys

theorem scanHeaderLine_spec {p : Progress} {buf : List UInt8} (hinv : Inv header entry p buf)
    (hnone : p.lineEnd = none) :
    LineFound p (scanHeaderLine p buf).2 buf (scanHeaderLine p buf).1 ∧
      Inv header entry (scanHeaderLine p buf).2 buf := by
  have hsplit := firstLf_split hinv.scannedLe hinv.scannedNoLf
  have hframe : p.frameEnd = none := by
    cases hfe : p.frameEnd with
    | none => rfl
    | some fe =>
      obtain ⟨h, _, hline, _⟩ := hinv.frame fe hfe
      rw [hnone] at hline; cases hline
  have hroster : ¬ p.headerEnd + 1 ≤ p.cursor := fun hle => by
    have := hinv.rosterLine hle; rw [hnone] at this; cases this
  unfold scanHeaderLine
  simp only [Nat.min_eq_left hinv.scannedLe]
  cases hd : firstLf (buf.drop p.lineScannedTo) with
  | some r =>
    rw [hd] at hsplit
    simp only [Option.map_some] at hsplit
    refine ⟨⟨by rw [hsplit, Nat.add_comm], fun h hh => by simp at hh ⊢; exact hh,
      rfl, rfl, rfl, rfl, rfl, rfl⟩, ?_⟩
    exact {
      lineEnd := fun e he => by simp at he; rw [hsplit, ← he, Nat.add_comm]
      scannedLe := hinv.scannedLe
      scannedNoLf := hinv.scannedNoLf
      frame := fun fe hfe => by simp [hframe] at hfe
      rosterLine := fun hle => absurd hle hroster
      roster := hinv.roster }
  | none =>
    rw [hd] at hsplit
    simp only [Option.map_none] at hsplit
    refine ⟨⟨hsplit.symm, fun h hh => by simp at hh, rfl, rfl, rfl, rfl, rfl, rfl⟩, ?_⟩
    exact {
      lineEnd := fun e he => by simp [hnone] at he
      scannedLe := Nat.le_refl _
      scannedNoLf := by simp only [List.take_length]; exact hsplit
      frame := fun fe hfe => by simp [hframe] at hfe
      rosterLine := fun hle => absurd hle hroster
      roster := hinv.roster }

theorem findHeaderLineEnd_spec {p : Progress} {buf : List UInt8} (hinv : Inv header entry p buf) :
    LineFound p (findHeaderLineEnd p buf).2 buf (findHeaderLineEnd p buf).1 ∧
      Inv header entry (findHeaderLineEnd p buf).2 buf := by
  unfold findHeaderLineEnd
  cases hline : p.lineEnd with
  | none => exact scanHeaderLine_spec header entry hinv hline
  | some e =>
    have hfirst := hinv.lineEnd e hline
    have hlt := firstLf_lt hfirst
    simp only [hlt, ↓reduceIte]
    exact ⟨⟨hfirst.symm, fun h hh => by simp at hh; rw [hline, hh], rfl, rfl, rfl, rfl, rfl, rfl⟩,
      hinv⟩

def rosterOutcome (buf : List UInt8) (start count : Nat) : Outcome :=
  match scanEntries entry buf start count with
  | .ends e => .parsed e
  | .incomplete => .incomplete
  | .invalid => .error

structure RosterState (buf : List UInt8) (start count : Nat) (q : Progress) : Prop where
  done : q.entriesDone ≤ count
  scanned : scanEntries entry buf start q.entriesDone = .ends q.cursor

theorem scanRoster_spec {buf : List UInt8} {start count : Nat} :
    ∀ (fuel : Nat) (q : Progress), RosterState entry buf start count q →
      fuel = count - q.entriesDone →
      (scanRoster entry buf count q fuel).1 = rosterOutcome entry buf start count ∧
        RosterState entry buf start count (scanRoster entry buf count q fuel).2 ∧
        (scanRoster entry buf count q fuel).2.headerEnd = q.headerEnd ∧
        (scanRoster entry buf count q fuel).2.joinedCount = q.joinedCount ∧
        (scanRoster entry buf count q fuel).2.lineEnd = q.lineEnd ∧
        (scanRoster entry buf count q fuel).2.lineScannedTo = q.lineScannedTo ∧
        (scanRoster entry buf count q fuel).2.frameEnd = q.frameEnd
  | 0, q, hq, hfuel => by
    have hdone : q.entriesDone = count := by have := hq.done; omega
    refine ⟨?_, hq, rfl, rfl, rfl, rfl, rfl⟩
    simp only [scanRoster, rosterOutcome, ← hdone, hq.scanned]
  | fuel + 1, q, hq, hfuel => by
    have hlt : q.entriesDone < count := by omega
    have hall := scanEntries_add entry (count - q.entriesDone) hq.scanned
    rw [show q.entriesDone + (count - q.entriesDone) = count by omega, ← hfuel] at hall
    have hone := scanEntries_add entry 1 hq.scanned
    unfold scanRoster
    simp only [hlt, ↓reduceIte]
    split
    · rename_i next hentry
      have e1 : scanEntries entry buf q.cursor 1 = .ends next := by simp [scanEntries, hentry]
      have hq2 : RosterState entry buf start count
          { q with cursor := next, entriesDone := q.entriesDone + 1 } :=
        ⟨by simp; omega, by simpa [e1] using hone⟩
      exact scanRoster_spec fuel _ hq2 (by simp; omega)
    · rename_i hentry
      have e2 : scanEntries entry buf q.cursor (fuel + 1) = .incomplete := by
        simp [scanEntries, hentry]
      exact ⟨by simp only [rosterOutcome, hall, e2], hq, rfl, rfl, rfl, rfl, rfl⟩
    · rename_i hentry
      have e2 : scanEntries entry buf q.cursor (fuel + 1) = .invalid := by
        simp [scanEntries, hentry]
      exact ⟨by simp only [rosterOutcome, hall, e2], hq, rfl, rfl, rfl, rfl, rfl⟩

theorem parseWithMode_spec {p : Progress} {buf : List UInt8} (hinv : Inv header entry p buf)
    (charged : Bool) :
    (parseWithMode header entry p buf charged).1 = oneShot header entry buf charged ∧
      Inv header entry (parseWithMode header entry p buf charged).2 buf := by
  obtain ⟨hfound, hinv1⟩ := findHeaderLineEnd_spec header entry hinv
  unfold parseWithMode oneShot
  generalize findHeaderLineEnd p buf = r at hfound hinv1
  obtain ⟨found, p1⟩ := r
  simp only at hfound hinv1
  rw [← hfound.found]
  cases found with
  | none => exact ⟨rfl, hinv1⟩
  | some h =>
    have hline1 : p1.lineEnd = some h := hfound.lineEnd h rfl
    have hfirst : firstLf buf = some h := hinv1.lineEnd h hline1
    simp only
    cases hh : header (buf.take h) with
    | invalid => exact ⟨rfl, hinv1⟩
    | fixed n => exact ⟨rfl, hinv1⟩
    | multi k n =>
      have hfresh : Inv header entry { p1 with frameEnd := some (h + 1 + n), frameKeys := k } buf :=
        { lineEnd := hinv1.lineEnd
          scannedLe := hinv1.scannedLe
          scannedNoLf := hinv1.scannedNoLf
          frame := fun fe hfe => by simp at hfe; exact ⟨h, n, hline1, hh, hfe.symm⟩
          rosterLine := hinv1.rosterLine
          roster := hinv1.roster }
      cases hfe : p1.frameEnd with
      | none =>
        simp only
        by_cases hlen : buf.length < h + 1 + n
        · simp [hlen, hfresh]
        · cases charged <;> simp [hlen, hfresh]
      | some fe =>
        obtain ⟨h', n', hline', hh', hfe'⟩ := hinv1.frame fe hfe
        rw [hline1] at hline'
        cases hline'
        rw [hh] at hh'
        cases hh'
        subst hfe'
        simp only
        by_cases hlen : buf.length < h + 1 + n
        · simp [hlen, hinv1]
        · cases charged <;> simp [hlen, hinv1, hfresh]
    | roster f c =>
      simp only
      by_cases hlen : buf.length < h + 1 + f
      · refine ⟨by simp [hlen], by simpa [hlen] using hinv1⟩
      · simp only [hlen, ↓reduceIte]
        set resumable := p1.headerEnd = h ∧ p1.joinedCount = c ∧ h + 1 + f ≤ p1.cursor ∧
          p1.entriesDone ≤ c ∧ p1.cursor ≤ buf.length
        set p0 : Progress :=
          { headerEnd := h, joinedCount := c,
            cursor := if resumable then p1.cursor else h + 1 + f,
            entriesDone := if resumable then p1.entriesDone else 0,
            lineEnd := some h, lineScannedTo := p1.lineScannedTo,
            frameEnd := none, frameKeys := 0 } with hp0
        have hstate : RosterState entry buf (h + 1 + f) c p0 := by
          by_cases hres : resumable
          · obtain ⟨hhe, hjc, hcur, hdone, _⟩ := id hres
            refine ⟨by simp [p0, hres, hdone], ?_⟩
            simp only [p0, hres]
            have := hinv1.roster f (by rw [hhe, hjc]; exact hh) (by rw [hhe]; exact hcur)
              (by rw [hjc]; exact hdone)
            rw [hhe] at this
            exact this
          · exact ⟨by simp [p0, hres], by simp [p0, hres, scanEntries]⟩
        obtain ⟨hout, hstate', hhe, hjc, hle, hst, hfr⟩ :=
          scanRoster_spec entry (c - p0.entriesDone) p0 hstate rfl
        refine ⟨by rw [hout]; rfl, ?_⟩
        exact {
          lineEnd := fun e he => by rw [hle] at he; simp [p0] at he; rw [← he]; exact hfirst
          scannedLe := by rw [hst]; exact hinv1.scannedLe
          scannedNoLf := by rw [hst]; exact hinv1.scannedNoLf
          frame := fun fe hfe => by rw [hfr] at hfe; simp [p0] at hfe
          rosterLine := fun _ => by rw [hle, hhe]
          roster := fun f' hh' _ _ => by
            rw [hhe, hjc] at hh'
            rw [hh] at hh'
            cases hh'
            rw [hhe]
            exact hstate'.scanned }

theorem parseResumable_spec (hstable : EntryStable entry) {p : Progress} {buf : List UInt8}
    (hinv : Inv header entry p buf) (charged : Bool) :
    (parseResumable header entry p buf charged).1 = oneShot header entry buf charged ∧
      ∀ more, Inv header entry (parseResumable header entry p buf charged).2 (buf ++ more) := by
  obtain ⟨hout, hinv'⟩ := parseWithMode_spec header entry hinv charged
  unfold parseResumable
  generalize parseWithMode header entry p buf charged = r at hout hinv'
  obtain ⟨outcome, q⟩ := r
  simp only at hout hinv'
  cases outcome <;> simp only <;>
    first
    | exact ⟨hout, fun more => hinv'.append header entry hstable more⟩
    | exact ⟨hout, fun more => inv_default header entry _⟩

def resumeAll : Progress → List UInt8 → Bool → List (List UInt8 × Bool) → Outcome
  | p, buf, charged, [] => (parseResumable header entry p buf charged).1
  | p, buf, charged, (chunk, next) :: rest =>
    resumeAll (parseResumable header entry p buf charged).2 (buf ++ chunk) next rest

theorem resumeAll_eq_oneShot (hstable : EntryStable entry) :
    ∀ (rest : List (List UInt8 × Bool)) (p : Progress) (buf : List UInt8) (charged : Bool),
      Inv header entry p buf →
      resumeAll header entry p buf charged rest =
        oneShot header entry (buf ++ (rest.map Prod.fst).flatten)
          ((charged :: rest.map Prod.snd).getLast (by simp))
  | [], p, buf, charged, hinv => by
    simp [resumeAll, (parseResumable_spec header entry hstable hinv charged).1]
  | (chunk, next) :: rest, p, buf, charged, hinv => by
    have := (parseResumable_spec header entry hstable hinv charged).2 chunk
    simp only [resumeAll]
    rw [resumeAll_eq_oneShot hstable rest _ _ next this]
    simp [List.append_assoc]

theorem resumable_parse_matches_one_shot (hstable : EntryStable entry)
    (first : List UInt8) (charged : Bool) (rest : List (List UInt8 × Bool)) :
    resumeAll header entry {} first charged rest =
      oneShot header entry (first ++ (rest.map Prod.fst).flatten)
        ((charged :: rest.map Prod.snd).getLast (by simp)) :=
  resumeAll_eq_oneShot header entry hstable rest {} first charged (inv_default header entry first)

theorem parseResumable_fresh (buf : List UInt8) (charged : Bool) :
    (parseResumable header entry {} buf charged).1 = oneShot header entry buf charged :=
  (parseWithMode_spec header entry (inv_default header entry buf) charged).1 ▸ by
    unfold parseResumable
    generalize parseWithMode header entry {} buf charged = r
    obtain ⟨outcome, q⟩ := r
    cases outcome <;> rfl

def EntryPrefix : Prop :=
  ∀ buf more at_ next, entry (buf ++ more) at_ = .ends next →
    if next ≤ buf.length then entry buf at_ = .ends next else entry buf at_ = .incomplete

def Outcome.frameLen : Outcome → Option Nat
  | .parsed n => some n
  | .chargeRequired _ n => some n
  | _ => none

theorem scanEntries_prefix (hprefix : EntryPrefix entry) {buf more : List UInt8} :
    ∀ {at_ n e}, scanEntries entry (buf ++ more) at_ n = .ends e → buf.length < e →
      scanEntries entry buf at_ n = .incomplete ∨ buf.length < at_
  | at_, 0, e, h, hlt => by
    simp only [scanEntries] at h; cases h; exact Or.inr hlt
  | at_, n + 1, e, h, hlt => by
    unfold scanEntries at h ⊢
    cases hfull : entry (buf ++ more) at_ with
    | ends next =>
      rw [hfull] at h
      have := hprefix buf more at_ next hfull
      by_cases hle : next ≤ buf.length
      · simp only [hle, ↓reduceIte] at this
        rw [this]
        rcases scanEntries_prefix hprefix h hlt with hinc | hbeyond
        · exact Or.inl hinc
        · omega
      · simp only [hle, ↓reduceIte] at this
        rw [this]
        exact Or.inl rfl
    | incomplete => rw [hfull] at h; cases h
    | invalid => rw [hfull] at h; cases h

theorem oneShot_prefix (hprefix : EntryPrefix entry) {buf more : List UInt8} {charged : Bool}
    {n : Nat} (hlen : (oneShot header entry (buf ++ more) charged).frameLen = some n)
    (hshort : buf.length < n) : oneShot header entry buf charged = .incomplete := by
  unfold oneShot at hlen ⊢
  cases hb : firstLf buf with
  | none => rfl
  | some h =>
    rw [firstLf_append hb] at hlen
    have hle := Nat.le_of_lt (firstLf_lt hb)
    simp only at hlen ⊢
    rw [take_append_of_le hle] at hlen
    cases hh : header (buf.take h) with
    | invalid => rw [hh] at hlen; simp [Outcome.frameLen] at hlen
    | fixed k =>
      rw [hh] at hlen
      simp only at hlen ⊢
      split at hlen
      · simp [Outcome.frameLen] at hlen
      · simp [Outcome.frameLen] at hlen; subst hlen; simp [hshort]
    | multi k m =>
      rw [hh] at hlen
      simp only at hlen ⊢
      split at hlen
      · simp [Outcome.frameLen] at hlen
      · split at hlen <;> simp [Outcome.frameLen] at hlen <;> subst hlen <;> simp [hshort]
    | roster f c =>
      rw [hh] at hlen
      simp only at hlen ⊢
      by_cases hb' : buf.length < h + 1 + f
      · simp [hb']
      · simp only [hb', ↓reduceIte]
        split at hlen
        · simp [Outcome.frameLen] at hlen
        · rename_i hfull
          cases hscan : scanEntries entry (buf ++ more) (h + 1 + f) c with
          | ends e =>
            rw [hscan] at hlen
            simp [Outcome.frameLen] at hlen
            subst hlen
            rcases scanEntries_prefix entry hprefix hscan hshort with hinc | hbeyond
            · simp [hinc]
            · omega
          | incomplete => rw [hscan] at hlen; simp [Outcome.frameLen] at hlen
          | invalid => rw [hscan] at hlen; simp [Outcome.frameLen] at hlen

theorem oneShot_extend (hstable : EntryStable entry) {buf : List UInt8} (more : List UInt8)
    {charged : Bool} {n : Nat} (hlen : (oneShot header entry buf charged).frameLen = some n) :
    oneShot header entry (buf ++ more) charged = oneShot header entry buf charged := by
  unfold oneShot at hlen ⊢
  cases hb : firstLf buf with
  | none => rw [hb] at hlen; simp [Outcome.frameLen] at hlen
  | some h =>
    rw [hb] at hlen
    rw [firstLf_append hb]
    have hle := Nat.le_of_lt (firstLf_lt hb)
    simp only at hlen ⊢
    rw [take_append_of_le hle]
    have hlong : ∀ k, ¬ buf.length < k → ¬ (buf ++ more).length < k := by
      intro k hk; simp only [List.length_append]; omega
    cases hh : header (buf.take h) with
    | invalid => rfl
    | fixed k =>
      rw [hh] at hlen
      simp only at hlen ⊢
      split at hlen
      · simp [Outcome.frameLen] at hlen
      · rename_i hk; have := hlong _ hk; simp only [hk, this, ↓reduceIte]
    | multi k m =>
      rw [hh] at hlen
      simp only at hlen ⊢
      split at hlen
      · simp [Outcome.frameLen] at hlen
      · rename_i hk; have := hlong _ hk; simp only [hk, this, ↓reduceIte]
    | roster f c =>
      rw [hh] at hlen
      simp only at hlen ⊢
      split at hlen
      · simp [Outcome.frameLen] at hlen
      · rename_i hk
        simp only [hk, hlong _ hk, ↓reduceIte]
        cases hscan : scanEntries entry buf (h + 1 + f) c with
        | ends e => rw [scanEntries_append entry hstable hscan]
        | incomplete => rw [hscan] at hlen; simp [Outcome.frameLen] at hlen
        | invalid => rw [hscan] at hlen; simp [Outcome.frameLen] at hlen

end Nanocached.Parser

end
