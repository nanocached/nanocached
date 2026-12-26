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

structure RosterScan where
  fieldsLen : Nat
  count : Nat
  cursor : Nat := 0
  entriesDone : Nat := 0

structure Progress where
  lineEnd : Option Nat := none
  lineScannedTo : Nat := 0
  frameEnd : Option Nat := none
  multiKey : Option Nat := none
  roster : Option RosterScan := none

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

def scanRoster (buf : List UInt8) (r : RosterScan) : Nat → Outcome × RosterScan
  | 0 => (.parsed r.cursor, r)
  | fuel + 1 =>
    if r.entriesDone < r.count then
      match entry buf r.cursor with
      | .ends next =>
        scanRoster buf { r with cursor := next, entriesDone := r.entriesDone + 1 } fuel
      | .incomplete => (.incomplete, r)
      | .invalid => (.error, r)
    else (.parsed r.cursor, r)

def parseRoster (h : Nat) (r : RosterScan) (buf : List UInt8) : Outcome × RosterScan :=
  let start := h + 1 + r.fieldsLen
  if buf.length < start then (.incomplete, r)
  else
    let r := { r with cursor := if r.entriesDone = 0 then start else r.cursor }
    scanRoster entry buf r (r.count - r.entriesDone)

def frameGate (p : Progress) (buf : List UInt8) (charged : Bool) : Option Outcome :=
  match p.frameEnd with
  | none => none
  | some frameEnd =>
    if buf.length < frameEnd then some .incomplete
    else
      match p.multiKey with
      | some keys => if charged then none else some (.chargeRequired keys frameEnd)
      | none => none

def parseHeader (h : Nat) (p : Progress) (buf : List UInt8) (charged : Bool) :
    Outcome × Progress :=
  match header (buf.take h) with
  | .invalid => (.error, p)
  | .fixed n =>
    if buf.length < h + 1 + n then (.incomplete, { p with frameEnd := some (h + 1 + n) })
    else (.parsed (h + 1 + n), p)
  | .multi k n =>
    let p := { p with frameEnd := some (h + 1 + n), multiKey := some k }
    ((frameGate p buf charged).getD (.parsed (h + 1 + n)), p)
  | .roster f c =>
    let (outcome, r) := parseRoster entry h { fieldsLen := f, count := c } buf
    (outcome, { p with roster := some r })

def parseWithMode (p : Progress) (buf : List UInt8) (charged : Bool) : Outcome × Progress :=
  match findHeaderLineEnd p buf with
  | (none, p) => (.incomplete, p)
  | (some h, p) =>
    match frameGate p buf charged with
    | some outcome => (outcome, p)
    | none =>
      match p.roster with
      | some r =>
        let (outcome, r) := parseRoster entry h r buf
        (outcome, { p with roster := some r })
      | none => parseHeader header entry h p buf charged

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

structure RosterState (buf : List UInt8) (start : Nat) (r : RosterScan) : Prop where
  done : r.entriesDone ≤ r.count
  scanned : r.entriesDone ≠ 0 → scanEntries entry buf start r.entriesDone = .ends r.cursor

structure Inv (p : Progress) (buf : List UInt8) : Prop where
  lineEnd : ∀ e, p.lineEnd = some e → firstLf buf = some e
  scannedLe : p.lineScannedTo ≤ buf.length
  scannedNoLf : firstLf (buf.take p.lineScannedTo) = none
  frame : ∀ fe, p.frameEnd = some fe → ∃ h n, p.lineEnd = some h ∧ fe = h + 1 + n ∧
    (header (buf.take h) = .fixed n ∨ ∃ k, header (buf.take h) = .multi k n ∧ p.multiKey = some k)
  multiKey : ∀ k, p.multiKey = some k →
    ∃ h n, p.lineEnd = some h ∧ header (buf.take h) = .multi k n
  roster : ∀ r, p.roster = some r → ∃ h, p.lineEnd = some h ∧
    header (buf.take h) = .roster r.fieldsLen r.count ∧
    RosterState entry buf (h + 1 + r.fieldsLen) r

theorem inv_default (buf : List UInt8) : Inv header entry {} buf where
  lineEnd := by intro e h; cases h
  scannedLe := Nat.zero_le _
  scannedNoLf := by simp [firstLf]
  frame := by intro fe h; cases h
  multiKey := by intro k h; cases h
  roster := by intro r h; cases h

theorem Inv.append (hstable : EntryStable entry) {p : Progress} {buf : List UInt8}
    (hinv : Inv header entry p buf) (more : List UInt8) : Inv header entry p (buf ++ more) := by
  have hheader : ∀ {h}, p.lineEnd = some h → (buf ++ more).take h = buf.take h := fun hline =>
    take_append_of_le (Nat.le_of_lt (firstLf_lt (hinv.lineEnd _ hline)))
  exact {
    lineEnd := fun e he => firstLf_append (hinv.lineEnd e he)
    scannedLe := by simp only [List.length_append]; have := hinv.scannedLe; omega
    scannedNoLf := by rw [take_append_of_le hinv.scannedLe]; exact hinv.scannedNoLf
    frame := fun fe hfe => by
      obtain ⟨h, n, hline, hrest⟩ := hinv.frame fe hfe
      exact ⟨h, n, hline, by rw [hheader hline]; exact hrest⟩
    multiKey := fun k hk => by
      obtain ⟨h, n, hline, hrest⟩ := hinv.multiKey k hk
      exact ⟨h, n, hline, by rw [hheader hline]; exact hrest⟩
    roster := fun r hr => by
      obtain ⟨h, hline, hh, hstate⟩ := hinv.roster r hr
      exact ⟨h, hline, by rw [hheader hline]; exact hh, hstate.done,
        fun hne => scanEntries_append entry hstable (hstate.scanned hne)⟩ }

structure LineFound (q : Progress) (buf : List UInt8) (result : Option Nat) : Prop where
  found : result = firstLf buf
  lineEnd : ∀ h, result = some h → q.lineEnd = some h

theorem scanHeaderLine_spec {p : Progress} {buf : List UInt8} (hinv : Inv header entry p buf)
    (hnone : p.lineEnd = none) :
    LineFound (scanHeaderLine p buf).2 buf (scanHeaderLine p buf).1 ∧
      Inv header entry (scanHeaderLine p buf).2 buf := by
  have hsplit := firstLf_split hinv.scannedLe hinv.scannedNoLf
  have hframe : ∀ fe, p.frameEnd ≠ some fe := fun fe hfe => by
    obtain ⟨h, _, hline, _⟩ := hinv.frame fe hfe
    rw [hnone] at hline; cases hline
  have hmulti : ∀ k, p.multiKey ≠ some k := fun k hk => by
    obtain ⟨h, _, hline, _⟩ := hinv.multiKey k hk
    rw [hnone] at hline; cases hline
  have hroster : ∀ r, p.roster ≠ some r := fun r hr => by
    obtain ⟨h, hline, _⟩ := hinv.roster r hr
    rw [hnone] at hline; cases hline
  unfold scanHeaderLine
  simp only [Nat.min_eq_left hinv.scannedLe]
  cases hd : firstLf (buf.drop p.lineScannedTo) with
  | some r =>
    rw [hd] at hsplit
    simp only [Option.map_some] at hsplit
    refine ⟨⟨by rw [hsplit, Nat.add_comm], fun h hh => by simp at hh ⊢; exact hh⟩, ?_⟩
    exact {
      lineEnd := fun e he => by simp at he; rw [hsplit, ← he, Nat.add_comm]
      scannedLe := hinv.scannedLe
      scannedNoLf := hinv.scannedNoLf
      frame := fun fe hfe => absurd hfe (hframe fe)
      multiKey := fun k hk => absurd hk (hmulti k)
      roster := fun r hr => absurd hr (hroster r) }
  | none =>
    rw [hd] at hsplit
    simp only [Option.map_none] at hsplit
    refine ⟨⟨hsplit.symm, fun h hh => by simp at hh⟩, ?_⟩
    exact {
      lineEnd := fun e he => by simp [hnone] at he
      scannedLe := Nat.le_refl _
      scannedNoLf := by simp only [List.take_length]; exact hsplit
      frame := fun fe hfe => absurd hfe (hframe fe)
      multiKey := fun k hk => absurd hk (hmulti k)
      roster := fun r hr => absurd hr (hroster r) }

theorem findHeaderLineEnd_spec {p : Progress} {buf : List UInt8} (hinv : Inv header entry p buf) :
    LineFound (findHeaderLineEnd p buf).2 buf (findHeaderLineEnd p buf).1 ∧
      Inv header entry (findHeaderLineEnd p buf).2 buf := by
  unfold findHeaderLineEnd
  cases hline : p.lineEnd with
  | none => exact scanHeaderLine_spec header entry hinv hline
  | some e =>
    have hfirst := hinv.lineEnd e hline
    have hlt := firstLf_lt hfirst
    simp only [hlt, ↓reduceIte]
    exact ⟨⟨hfirst.symm, fun h hh => by simp at hh; rw [hline, hh]⟩, hinv⟩

def rosterOutcome (buf : List UInt8) (start count : Nat) : Outcome :=
  match scanEntries entry buf start count with
  | .ends e => .parsed e
  | .incomplete => .incomplete
  | .invalid => .error

theorem scanRoster_spec {buf : List UInt8} {start : Nat} :
    ∀ (fuel : Nat) (r : RosterScan), r.entriesDone ≤ r.count →
      scanEntries entry buf start r.entriesDone = .ends r.cursor →
      fuel = r.count - r.entriesDone →
      (scanRoster entry buf r fuel).1 = rosterOutcome entry buf start r.count ∧
        RosterState entry buf start (scanRoster entry buf r fuel).2 ∧
        (scanRoster entry buf r fuel).2.fieldsLen = r.fieldsLen ∧
        (scanRoster entry buf r fuel).2.count = r.count
  | 0, r, hle, hscanned, hfuel => by
    have hdone : r.entriesDone = r.count := by omega
    refine ⟨?_, ⟨hle, fun _ => hscanned⟩, rfl, rfl⟩
    simp only [scanRoster, rosterOutcome, ← hdone, hscanned]
  | fuel + 1, r, hle, hscanned, hfuel => by
    have hlt : r.entriesDone < r.count := by omega
    have hall := scanEntries_add entry (r.count - r.entriesDone) hscanned
    rw [show r.entriesDone + (r.count - r.entriesDone) = r.count by omega, ← hfuel] at hall
    have hone := scanEntries_add entry 1 hscanned
    unfold scanRoster
    simp only [hlt, ↓reduceIte]
    split
    · rename_i next hentry
      have e1 : scanEntries entry buf r.cursor 1 = .ends next := by simp [scanEntries, hentry]
      exact scanRoster_spec fuel { r with cursor := next, entriesDone := r.entriesDone + 1 }
        (by simp; omega) (by simpa [e1] using hone) (by simp; omega)
    · rename_i hentry
      have e2 : scanEntries entry buf r.cursor (fuel + 1) = .incomplete := by
        simp [scanEntries, hentry]
      exact ⟨by simp only [rosterOutcome, hall, e2], ⟨hle, fun _ => hscanned⟩, rfl, rfl⟩
    · rename_i hentry
      have e2 : scanEntries entry buf r.cursor (fuel + 1) = .invalid := by
        simp [scanEntries, hentry]
      exact ⟨by simp only [rosterOutcome, hall, e2], ⟨hle, fun _ => hscanned⟩, rfl, rfl⟩

def headerOutcome (buf : List UInt8) (h : Nat) (charged : Bool) : Header → Outcome
  | .invalid => .error
  | .fixed n => if buf.length < h + 1 + n then .incomplete else .parsed (h + 1 + n)
  | .multi k n =>
    if buf.length < h + 1 + n then .incomplete
    else if charged then .parsed (h + 1 + n) else .chargeRequired k (h + 1 + n)
  | .roster f c =>
    if buf.length < h + 1 + f then .incomplete else rosterOutcome entry buf (h + 1 + f) c

theorem oneShot_eq_headerOutcome {buf : List UInt8} {h : Nat} (hh : firstLf buf = some h)
    (charged : Bool) :
    oneShot header entry buf charged = headerOutcome entry buf h charged (header (buf.take h)) := by
  unfold oneShot headerOutcome rosterOutcome
  rw [hh]

theorem parseRoster_spec {buf : List UInt8} {h : Nat} {r : RosterScan} (charged : Bool)
    (hstate : RosterState entry buf (h + 1 + r.fieldsLen) r) :
    (parseRoster entry h r buf).1 =
        headerOutcome entry buf h charged (.roster r.fieldsLen r.count) ∧
      RosterState entry buf (h + 1 + r.fieldsLen) (parseRoster entry h r buf).2 ∧
      (parseRoster entry h r buf).2.fieldsLen = r.fieldsLen ∧
      (parseRoster entry h r buf).2.count = r.count := by
  unfold parseRoster headerOutcome
  by_cases hlen : buf.length < h + 1 + r.fieldsLen
  · simp [hlen, hstate]
  · simp only [hlen, ↓reduceIte]
    refine scanRoster_spec entry _ _ hstate.done ?_ rfl
    by_cases hzero : r.entriesDone = 0
    · simp [hzero, scanEntries]
    · simpa [hzero] using hstate.scanned hzero

theorem Inv.withRoster {p : Progress} {buf : List UInt8} {h : Nat} {r : RosterScan}
    (hinv : Inv header entry p buf) (hline : p.lineEnd = some h)
    (hh : header (buf.take h) = .roster r.fieldsLen r.count)
    (hstate : RosterState entry buf (h + 1 + r.fieldsLen) r) :
    Inv header entry { p with roster := some r } buf :=
  { lineEnd := hinv.lineEnd
    scannedLe := hinv.scannedLe
    scannedNoLf := hinv.scannedNoLf
    frame := hinv.frame
    multiKey := hinv.multiKey
    roster := fun r' hr => by cases hr; exact ⟨h, hline, hh, hstate⟩ }

theorem parseHeader_spec {p : Progress} {buf : List UInt8} {h : Nat} (charged : Bool)
    (hinv : Inv header entry p buf) (hline : p.lineEnd = some h) :
    (parseHeader header entry h p buf charged).1 =
        headerOutcome entry buf h charged (header (buf.take h)) ∧
      Inv header entry (parseHeader header entry h p buf charged).2 buf := by
  unfold parseHeader
  cases hh : header (buf.take h) with
  | invalid => exact ⟨rfl, hinv⟩
  | fixed n =>
    have hframe : Inv header entry { p with frameEnd := some (h + 1 + n) } buf :=
      { lineEnd := hinv.lineEnd
        scannedLe := hinv.scannedLe
        scannedNoLf := hinv.scannedNoLf
        frame := fun fe hfe => by cases hfe; exact ⟨h, n, hline, rfl, Or.inl hh⟩
        multiKey := hinv.multiKey
        roster := hinv.roster }
    by_cases hlen : buf.length < h + 1 + n
    · simp [headerOutcome, hlen, hframe]
    · simp [headerOutcome, hlen, hinv]
  | multi k n =>
    refine ⟨?_, ?_⟩
    · by_cases hlen : buf.length < h + 1 + n
      · simp [headerOutcome, frameGate, hlen]
      · cases charged <;> simp [headerOutcome, frameGate, hlen]
    · exact {
        lineEnd := hinv.lineEnd
        scannedLe := hinv.scannedLe
        scannedNoLf := hinv.scannedNoLf
        frame := fun fe hfe => by cases hfe; exact ⟨h, n, hline, rfl, Or.inr ⟨k, hh, rfl⟩⟩
        multiKey := fun k' hk => by cases hk; exact ⟨h, n, hline, hh⟩
        roster := hinv.roster }
  | roster f c =>
    obtain ⟨hout, hstate, hf, hc⟩ := parseRoster_spec entry (buf := buf) (h := h)
      (r := { fieldsLen := f, count := c }) charged ⟨Nat.zero_le _, fun hne => absurd rfl hne⟩
    exact ⟨hout, hinv.withRoster header entry hline (by rw [hf, hc]; exact hh)
      (by rw [hf]; exact hstate)⟩

theorem frameGate_spec {p : Progress} {buf : List UInt8} {h : Nat} {charged : Bool}
    {outcome : Outcome} (hinv : Inv header entry p buf) (hline : p.lineEnd = some h)
    (hgate : frameGate p buf charged = some outcome) :
    outcome = headerOutcome entry buf h charged (header (buf.take h)) := by
  unfold frameGate at hgate
  cases hfe : p.frameEnd with
  | none => simp [hfe] at hgate
  | some fe =>
    obtain ⟨h', n, hline', rfl, hheader⟩ := hinv.frame fe hfe
    rw [hline] at hline'
    cases hline'
    by_cases hlen : buf.length < h + 1 + n
    · rcases hheader with hh | ⟨k, hh, _⟩ <;>
        simpa [hfe, hlen, hh, headerOutcome] using hgate.symm
    · cases hk : p.multiKey with
      | none => simp [hfe, hlen, hk] at hgate
      | some k =>
        obtain ⟨h', n', hline', hh'⟩ := hinv.multiKey k hk
        rw [hline] at hline'
        cases hline'
        rcases hheader with hh | ⟨k', hh, _⟩
        · rw [hh] at hh'; cases hh'
        · rw [hh] at hh'
          cases hh'
          cases charged <;> simp [hfe, hlen, hk] at hgate
          simp [hh, headerOutcome, hlen, hgate]

theorem parseWithMode_spec {p : Progress} {buf : List UInt8} (hinv : Inv header entry p buf)
    (charged : Bool) :
    (parseWithMode header entry p buf charged).1 = oneShot header entry buf charged ∧
      Inv header entry (parseWithMode header entry p buf charged).2 buf := by
  obtain ⟨hfound, hinv1⟩ := findHeaderLineEnd_spec header entry hinv
  unfold parseWithMode
  generalize findHeaderLineEnd p buf = r at hfound hinv1
  obtain ⟨found, p1⟩ := r
  simp only at hfound hinv1
  cases found with
  | none => exact ⟨by unfold oneShot; rw [← hfound.found], hinv1⟩
  | some h =>
    have hline : p1.lineEnd = some h := hfound.lineEnd h rfl
    rw [oneShot_eq_headerOutcome header entry hfound.found.symm]
    simp only
    cases hgate : frameGate p1 buf charged with
    | some outcome => exact ⟨frameGate_spec header entry hinv1 hline hgate, hinv1⟩
    | none =>
      cases hr : p1.roster with
      | none => exact parseHeader_spec header entry charged hinv1 hline
      | some r =>
        obtain ⟨h', hline', hh, hstate⟩ := hinv1.roster r hr
        rw [hline] at hline'
        cases hline'
        obtain ⟨hout, hstate', hf, hc⟩ := parseRoster_spec entry charged hstate
        rw [hh]
        exact ⟨hout, hinv1.withRoster header entry hline (by rw [hf, hc]; exact hh)
          (by rw [hf]; exact hstate')⟩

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
