module

public import Mathlib.Data.List.Lex
public import Mathlib.Data.List.Sort
public import Mathlib.Order.Prod.Lex.Basic

@[expose] public section

namespace Nanocached.Hrw

def fnvOffsetBasis : UInt64 := 0xcbf29ce484222325
def fnvPrime : UInt64 := 0x100000001b3

def fnv1aContinue (hash : UInt64) (bytes : List UInt8) : UInt64 :=
  bytes.foldl (fun hash byte => (hash ^^^ byte.toUInt64) * fnvPrime) hash

def fnv1a (bytes : List UInt8) : UInt64 := fnv1aContinue fnvOffsetBasis bytes

def fmix64 (hash : UInt64) : UInt64 :=
  let hash := hash ^^^ (hash >>> 33)
  let hash := hash * 0xff51afd7ed558ccd
  let hash := hash ^^^ (hash >>> 33)
  let hash := hash * 0xc4ceb9fe1a85ec53
  hash ^^^ (hash >>> 33)

def be32 (n : Nat) : List UInt8 :=
  [(n >>> 24).toUInt8, (n >>> 16).toUInt8, (n >>> 8).toUInt8, n.toUInt8]

def namespaceState (ns : List UInt8) : UInt64 :=
  if ns.isEmpty then fnvOffsetBasis
  else fnv1aContinue (fnv1a (be32 ns.length)) ns

def keyHash (ns key : List UInt8) : UInt64 :=
  fnv1aContinue (namespaceState ns) key

def score (name : List UInt8) (key : UInt64) : UInt64 := fmix64 (fnv1a name ^^^ key)

section Generic

variable {α β : Type*} [LinearOrder β] (rank : α → β)

def topBy (replicas : Nat) (nodes : List α) : List α :=
  (nodes.insertionSort (fun a b => rank a ≤ rank b)).take replicas

variable {rank}

private theorem pairwise_sorted (nodes : List α) :
    (nodes.insertionSort (fun a b => rank a ≤ rank b)).Pairwise (fun a b => rank a ≤ rank b) := by
  have : Std.Total (fun a b : α => rank a ≤ rank b) := ⟨fun a b => le_total (rank a) (rank b)⟩
  have : IsTrans α (fun a b => rank a ≤ rank b) := ⟨fun _ _ _ => le_trans⟩
  exact List.pairwise_insertionSort _ _

theorem topBy_perm (inj : Function.Injective rank) (replicas : Nat) {l₁ l₂ : List α}
    (h : l₁.Perm l₂) : topBy rank replicas l₁ = topBy rank replicas l₂ := by
  unfold topBy
  congr 1
  apply List.Perm.eq_of_pairwise _ (pairwise_sorted l₁) (pairwise_sorted l₂)
  · exact (List.perm_insertionSort _ l₁).trans (h.trans (List.perm_insertionSort _ l₂).symm)
  · intro a b _ _ hab hba
    exact inj (le_antisymm hab hba)

theorem take_erase_prefix [BEq α] [LawfulBEq α] (n : α) :
    ∀ (P Q : List α) (replicas : Nat), n ∉ P →
      ((P ++ n :: Q).take replicas).erase n <+: (P ++ Q).take replicas
  | [], Q, 0, _ => by simp
  | [], Q, k + 1, _ => by
      simpa using List.take_prefix_take_left (l := Q) (Nat.le_succ k)
  | _ :: _, _, 0, _ => by simp
  | a :: P, Q, k + 1, hn => by
      have ha : a ≠ n := fun h => hn (h ▸ List.mem_cons_self)
      have hP : n ∉ P := fun h => hn (List.mem_cons_of_mem a h)
      rw [List.cons_append, List.cons_append, List.take_succ_cons, List.take_succ_cons,
        List.erase_cons_tail (by simp [ha])]
      exact (List.prefix_cons_inj a).mpr (take_erase_prefix n P Q k hP)

theorem take_of_not_mem (n : α) :
    ∀ (P Q : List α) (replicas : Nat), n ∉ (P ++ n :: Q).take replicas →
      (P ++ n :: Q).take replicas = (P ++ Q).take replicas
  | [], Q, 0, _ => by simp
  | [], Q, k + 1, h => by simp at h
  | _ :: _, _, 0, _ => by simp
  | a :: P, Q, k + 1, h => by
      simp only [List.cons_append, List.take_succ_cons, List.mem_cons, not_or] at h ⊢
      rw [take_of_not_mem n P Q k h.2]

theorem topBy_cons [BEq α] [LawfulBEq α] (replicas : Nat) {n : α} {nodes : List α} (hn : n ∉ nodes) :
    (n ∉ topBy rank replicas (n :: nodes) →
        topBy rank replicas (n :: nodes) = topBy rank replicas nodes) ∧
      (topBy rank replicas (n :: nodes)).erase n <+: topBy rank replicas nodes := by
  set S := nodes.insertionSort (fun a b => rank a ≤ rank b)
  set p : α → Bool := fun b => decide ¬rank n ≤ rank b
  have hS : S.takeWhile p ++ S.dropWhile p = S := List.takeWhile_append_dropWhile
  have hnew : topBy rank replicas (n :: nodes) =
      (S.takeWhile p ++ n :: S.dropWhile p).take replicas := by
    simp only [topBy, List.insertionSort_cons, List.orderedInsert_eq_take_drop]
    rfl
  have hold : topBy rank replicas nodes = (S.takeWhile p ++ S.dropWhile p).take replicas := by
    rw [hS]; rfl
  have hnP : n ∉ S.takeWhile p := fun h =>
    hn ((List.mem_insertionSort _).1 ((List.takeWhile_sublist p).subset h))
  refine ⟨fun h => ?_, ?_⟩
  · rw [hnew] at h ⊢
    rw [hold]
    exact take_of_not_mem n _ _ _ h
  · rw [hnew, hold]
    exact take_erase_prefix n _ _ _ hnP

theorem gains_only_added [BEq α] [LawfulBEq α] (replicas : Nat) {n m : α} {nodes : List α}
    (hn : n ∉ nodes) (hm : m ∈ topBy rank replicas (n :: nodes))
    (hold : m ∉ topBy rank replicas nodes) : m = n := by
  by_contra hne
  have := (topBy_cons replicas hn).2.subset ((List.mem_erase_of_ne hne).2 hm)
  exact hold this

theorem loses_only_if_added [BEq α] [LawfulBEq α] (replicas : Nat) {n m : α} {nodes : List α}
    (hn : n ∉ nodes) (hm : m ∈ topBy rank replicas nodes)
    (hnew : m ∉ topBy rank replicas (n :: nodes)) : n ∈ topBy rank replicas (n :: nodes) := by
  by_contra h
  rw [(topBy_cons replicas hn).1 h] at hnew
  exact hnew hm

theorem displaced_at_most_one [BEq α] [LawfulBEq α] (replicas : Nat) {n : α} {nodes : List α}
    (hn : n ∉ nodes) :
    ((topBy rank replicas nodes).filter (· ∉ topBy rank replicas (n :: nodes))).length ≤ 1 := by
  by_cases hin : n ∈ topBy rank replicas (n :: nodes)
  · obtain ⟨rest, hrest⟩ := (topBy_cons (rank := rank) replicas hn).2
    have hfirst : ((topBy rank replicas (n :: nodes)).erase n).filter
        (· ∉ topBy rank replicas (n :: nodes)) = [] := by
      rw [List.filter_eq_nil_iff]
      intro m hm
      simpa using List.mem_of_mem_erase hm
    have hlen_old : (topBy rank replicas nodes).length = min replicas nodes.length := by
      simp [topBy]
    have hlen_new : (topBy rank replicas (n :: nodes)).length =
        min replicas (nodes.length + 1) := by
      simp only [topBy, List.length_take, List.length_insertionSort, List.length_cons]
    have hlen_erase := List.length_erase_of_mem hin
    have hlen_rest : rest.length = (topBy rank replicas nodes).length -
        ((topBy rank replicas (n :: nodes)).erase n).length := by
      rw [← hrest, List.length_append]; omega
    rw [← hrest, List.filter_append, hfirst, List.nil_append]
    calc (rest.filter (· ∉ topBy rank replicas (n :: nodes))).length ≤ rest.length :=
          List.length_filter_le _ _
      _ ≤ 1 := by omega
  · rw [← (topBy_cons (rank := rank) replicas hn).1 hin,
      List.filter_eq_nil_iff.2 (fun m hm => by simpa using hm)]
    simp

end Generic

def rankFor (key : UInt64) (name : List UInt8) : Lex (ℕᵒᵈ × List ℕ) :=
  toLex (OrderDual.toDual (score name key).toNat, name.map UInt8.toNat)

theorem rankFor_injective (key : UInt64) : Function.Injective (rankFor key) := by
  intro a b h
  have h2 := congrArg (fun x => (ofLex x).2) h
  simp only [rankFor, ofLex_toLex] at h2
  exact List.map_injective_iff.2 (fun x y hxy => UInt8.toNat_inj.1 hxy) h2

def owners (replicas : Nat) (nodes : List (List UInt8)) (ns key : List UInt8) :
    List (List UInt8) :=
  topBy (rankFor (keyHash ns key)) replicas nodes

theorem owners_perm (replicas : Nat) (ns key : List UInt8) {l₁ l₂ : List (List UInt8)}
    (h : l₁.Perm l₂) : owners replicas l₁ ns key = owners replicas l₂ ns key :=
  topBy_perm (rankFor_injective _) replicas h

theorem owners_of_join (replicas : Nat) (ns key : List UInt8) {n : List UInt8}
    {nodes : List (List UInt8)} (hn : n ∉ nodes) :
    (n ∉ owners replicas (n :: nodes) ns key →
        owners replicas (n :: nodes) ns key = owners replicas nodes ns key) ∧
      (owners replicas (n :: nodes) ns key).erase n <+: owners replicas nodes ns key :=
  topBy_cons replicas hn

theorem join_moves_only_keys_it_owns (replicas : Nat) (ns key : List UInt8) {n m : List UInt8}
    {nodes : List (List UInt8)} (hn : n ∉ nodes)
    (hmoved : m ∈ owners replicas (n :: nodes) ns key ↔ m ∉ owners replicas nodes ns key) :
    n ∈ owners replicas (n :: nodes) ns key := by
  by_cases hm : m ∈ owners replicas (n :: nodes) ns key
  · have := gains_only_added replicas hn hm (hmoved.1 hm)
    exact this ▸ hm
  · exact loses_only_if_added replicas hn (not_not.1 (fun h => hm (hmoved.2 h))) hm

theorem join_displaces_at_most_one (replicas : Nat) (ns key : List UInt8) {n : List UInt8}
    {nodes : List (List UInt8)} (hn : n ∉ nodes) :
    ((owners replicas nodes ns key).filter
        (· ∉ owners replicas (n :: nodes) ns key)).length ≤ 1 :=
  displaced_at_most_one replicas hn

theorem owners_of_leave (replicas : Nat) (ns key : List UInt8) {n : List UInt8}
    {nodes : List (List UInt8)} (hnodup : nodes.Nodup) (hn : n ∈ nodes) :
    (n ∉ owners replicas nodes ns key →
        owners replicas nodes ns key = owners replicas (nodes.erase n) ns key) ∧
      (owners replicas nodes ns key).erase n <+: owners replicas (nodes.erase n) ns key := by
  have hperm : nodes.Perm (n :: nodes.erase n) := List.perm_cons_erase hn
  rw [owners_perm replicas ns key hperm]
  exact owners_of_join replicas ns key (hnodup.not_mem_erase)

end Nanocached.Hrw

end
