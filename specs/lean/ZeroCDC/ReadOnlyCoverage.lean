import ZeroCDC.ReadOnlyRecovery

/-!
# What a forced walk can retire

The inputs are finite sets of ranks represented by lists. Each list describes
one available input at its own read, with no common snapshot requirement.
The lists need not have equal endpoints or disjoint names. Sorting all ranks
below is a specification of an indexed ordered read. Only the separate bounded
prefixes and point replies are needed by the merge.
-/

namespace ZeroCDC.ReadOnly.Coverage

/-! ## Ordered prefixes with duplicate keys across inputs -/

def insertSorted (k : Nat) : List Nat → List Nat
  | [] => [k]
  | x :: xs =>
    if k < x then k :: x :: xs else if k = x then x :: xs else x :: insertSorted k xs

theorem mem_insertSorted {j k : Nat} {xs : List Nat} :
    j ∈ insertSorted k xs ↔ j = k ∨ j ∈ xs := by
  induction xs with
  | nil => simp [insertSorted]
  | cons x xs ih =>
    simp only [insertSorted]
    split
    · simp
    · split <;> simp [ih] <;> grind

theorem insertSorted_strict (k : Nat) {xs : List Nat} (order : xs.Pairwise (· < ·)) :
    (insertSorted k xs).Pairwise (· < ·) := by
  induction xs with
  | nil => simp [insertSorted]
  | cons x xs ih =>
    obtain ⟨smaller, tail⟩ := List.pairwise_cons.mp order
    simp only [insertSorted]
    split
    · rename_i lt
      refine List.pairwise_cons.mpr ⟨?_, order⟩
      intro j h
      rcases List.mem_cons.mp h with rfl | hj
      · exact lt
      · exact Nat.lt_trans lt (smaller j hj)
    · split
      · exact order
      · refine List.pairwise_cons.mpr ⟨?_, ih tail⟩
        intro j h
        rcases mem_insertSorted.mp h with rfl | hj
        · omega
        · exact smaller j hj

def sortedKeys (xs : List Nat) := xs.foldr insertSorted []

theorem mem_sortedKeys {k : Nat} {xs : List Nat} : k ∈ sortedKeys xs ↔ k ∈ xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih => exact (mem_insertSorted (xs := sortedKeys xs)).trans (by rw [ih, List.mem_cons])

theorem sortedKeys_strict (xs : List Nat) : (sortedKeys xs).Pairwise (· < ·) := by
  induction xs with
  | nil => exact .nil
  | cons x xs ih => exact insertSorted_strict x ih

def takeKeys (limit : Nat) (xs : List Nat) : List Nat :=
  (sortedKeys xs).take limit

/-- If an input key is omitted, the entire page must be full of earlier keys.
In particular a short page cannot close a pass with a hidden tail. -/
structure Prefix (limit : Nat) (xs out : List Nat) : Prop where
  subset : out ⊆ xs
  sorted : out.Pairwise (· < ·)
  bounded : out.length ≤ limit
  omitted : ∀ k, k ∈ xs → k ∉ out → out.length = limit ∧ ∀ j, j ∈ out → j < k

variable {n k : Nat} {xs ys zs : List Nat}

theorem Prefix.nodup (p : Prefix n xs ys) : ys.Nodup :=
  p.sorted.imp (fun h => Nat.ne_of_lt h)

theorem takeKeys_prefix (n : Nat) (xs : List Nat) : Prefix n xs (takeKeys n xs) := by
  let all := sortedKeys xs
  have mem : ∀ j, j ∈ all ↔ j ∈ xs := fun _ => mem_sortedKeys
  have sorted : all.Pairwise (· < ·) := sortedKeys_strict xs
  change Prefix n xs (all.take n)
  refine ⟨fun {j} h => (mem j).mp (List.mem_of_mem_take h),
    sorted.sublist (List.take_sublist _ _), by rw [List.length_take]; omega, ?_⟩
  intro j hj absent
  have large : n < all.length := by
    apply Classical.byContradiction
    intro short
    exact absent (by rw [List.take_of_length_le (by omega : all.length ≤ n)]; exact (mem j).mpr hj)
  have tail : j ∈ all.drop n := by
    have h : j ∈ all.take n ++ all.drop n := by rw [List.take_append_drop]; exact (mem j).mpr hj
    exact (List.mem_append.mp h).resolve_left absent
  have order : (all.take n ++ all.drop n).Pairwise (· < ·) := by
    rw [List.take_append_drop]
    exact sorted
  exact ⟨by rw [List.length_take]; omega,
    fun i hi => (List.pairwise_append.mp order).2.2 i hi j tail⟩

/-- Discarding names is safe if each discarded name has enough *distinct*
smaller names left to fill a page. This need only hold for this acquisition. -/
def Earlier (n k : Nat) (xs : List Nat) : Prop :=
  ∃ ys : List Nat, ys ⊆ xs ∧ ys.Nodup ∧ ys.length = n ∧ ∀ j, j ∈ ys → j < k

structure Pruned (n : Nat) (xs ys : List Nat) : Prop where
  subset : ys ⊆ xs
  missing : ∀ k, k ∈ xs → k ∉ ys → Earlier n k ys

theorem Prefix.pruned (p : Prefix n xs ys) : Pruned n xs ys := by
  refine ⟨p.subset, ?_⟩
  intro j hj out
  exact ⟨ys, fun _ h => h, p.nodup, p.omitted j hj out⟩

theorem Earlier.weaken (e : Earlier n k xs) (sub : xs ⊆ ys) : Earlier n k ys := by
  obtain ⟨ws, part, h⟩ := e
  exact ⟨ws, List.Subset.trans part sub, h⟩

theorem Pruned.append {ws : List Nat} (p : Pruned n xs ys) (q : Pruned n zs ws) :
    Pruned n (xs ++ zs) (ys ++ ws) := by
  refine ⟨?_, ?_⟩
  · intro j h
    exact List.mem_append.mpr ((List.mem_append.mp h).imp (fun hj => p.subset hj)
      (fun hj => q.subset hj))
  · intro j h out
    rcases List.mem_append.mp h with a | b
    · exact (p.missing j a (fun m => out (List.mem_append.mpr (.inl m)))).weaken
        fun _ m => List.mem_append.mpr (.inl m)
    · exact (q.missing j b (fun m => out (List.mem_append.mpr (.inr m)))).weaken
        fun _ m => List.mem_append.mpr (.inr m)

/-- A second cut of the same size cannot jump over a key removed at the first.
This also applies when the two inputs have many duplicate names. -/
theorem Prefix.before (p : Prefix n xs ys) (e : Earlier n k xs) :
    ys.length = n ∧ ∀ j, j ∈ ys → j < k := by
  obtain ⟨ws, part, unique, full, early⟩ := e
  by_cases h : ws ⊆ ys
  · have lower := unique.length_le_of_subset h
    have upper := p.bounded
    refine ⟨by omega, ?_⟩
    intro j hj
    by_cases inW : j ∈ ws
    · exact early j inW
    have many := (List.nodup_cons.mpr ⟨inW, unique⟩).length_le_of_subset
      (show j :: ws ⊆ ys from fun _ hi => (List.mem_cons.mp hi).elim (fun eq => eq.symm ▸ hj)
        (fun a => h a))
    rw [List.length_cons] at many
    omega
  · have miss : ∃ x, x ∈ ws ∧ x ∉ ys := by
      apply Classical.byContradiction
      intro no
      exact h fun x m => Classical.byContradiction fun out => no ⟨x, m, out⟩
    obtain ⟨x, hx, out⟩ := miss
    obtain ⟨size, lt⟩ := p.omitted x (part hx) out
    exact ⟨size, fun j hj => Nat.lt_trans (lt j hj) (early x hx)⟩

theorem Prefix.restore (p : Prefix n ys zs) (trim : Pruned n xs ys) : Prefix n xs zs := by
  refine ⟨List.Subset.trans p.subset trim.subset, p.sorted, p.bounded, ?_⟩
  intro j hj out
  by_cases h : j ∈ ys
  · exact p.omitted j h out
  · exact p.before (trim.missing j hj h)

theorem union_prefix {ws : List Nat} (p : Prefix n xs ys) (q : Prefix n zs ws) :
    Prefix n (xs ++ zs) (takeKeys n (ys ++ ws)) :=
  (takeKeys_prefix _ _).restore (p.pruned.append q.pruned)

/-! ## Three inputs and an optional clip on the primary read -/

/-- Half-open rank coordinates as in `Cursor`. Zero represents an empty upper
bound. The last included key has rank one less than the upper bound. -/
def upper (xs : List Nat) : Nat :=
  match xs.max? with
  | none => 0
  | some j => j + 1

theorem below_upper (h : k ∈ xs) : k < upper xs := by
  unfold upper
  cases e : xs.max? with
  | none => simp [List.max?_eq_none_iff.mp e] at h
  | some j => exact Nat.lt_succ_of_le ((List.max?_eq_some_iff.mp e).2 k h)

theorem upper_le (h : ∀ j, j ∈ xs → j < k) : upper xs ≤ k := by
  unfold upper
  cases e : xs.max? with
  | none => exact Nat.zero_le _
  | some j => exact h j (List.max?_eq_some_iff.mp e).1

structure Inputs where
  source : List Nat
  inventory : List Nat
  revisits : List Nat
  sink : List Nat

/-- Only the route's own revisits participate here. A Preserve route supplies
an empty sink list. The caller restricts all inputs to its grant. -/
def Inputs.names (d : Inputs) := (d.inventory ++ d.revisits) ++ d.sink

def Inputs.all (d : Inputs) := d.source ++ d.names

def Inputs.localKeys (d : Inputs) (n : Nat) :=
  takeKeys n (takeKeys n d.inventory ++ takeKeys n d.revisits)

def Inputs.nominees (d : Inputs) (n : Nat) :=
  takeKeys n (d.localKeys n ++ takeKeys n d.sink)

theorem nominee_prefix (d : Inputs) (n : Nat) : Prefix n d.names (d.nominees n) :=
  union_prefix (union_prefix (takeKeys_prefix _ _) (takeKeys_prefix _ _)) (takeKeys_prefix _ _)

/-- A full candidate page can supply the inclusive high key for the source
query. In particular, a short candidate page never cuts off a source tail. -/
def Inputs.clipped (d : Inputs) (n : Nat) (clip : Bool) :=
  if clip ∧ (d.nominees n).length = n then
    d.source.filter (fun j => decide (j < upper (d.nominees n)))
  else d.source

def Inputs.fetched (d : Inputs) (n : Nat) (clip : Bool) :=
  takeKeys n (d.clipped n clip)

def Inputs.keys (d : Inputs) (n : Nat) (clip : Bool) :=
  takeKeys n (d.fetched n clip ++ d.nominees n)

theorem clip_safe (d : Inputs) (n : Nat) (clip : Bool) :
    Pruned n d.all (d.clipped n clip ++ d.names) := by
  unfold Inputs.clipped Inputs.all
  split
  · rename_i full
    refine ⟨?_, ?_⟩
    · intro j h
      exact List.mem_append.mpr ((List.mem_append.mp h).imp
        (fun hj => (List.mem_filter.mp hj).1) id)
    · intro j hj out
      have src := (List.mem_append.mp hj).resolve_right (fun mem => out (List.mem_append.mpr (.inr mem)))
      have bound : upper (d.nominees n) ≤ j := by
        apply Nat.le_of_not_gt
        intro lt
        exact out (List.mem_append.mpr (.inl (List.mem_filter.mpr ⟨src, decide_eq_true lt⟩)))
      have p := nominee_prefix d n
      exact ⟨d.nominees n, fun _ h => List.mem_append.mpr (.inr (p.subset h)),
        p.nodup, full.2, fun _ h => Nat.lt_of_lt_of_le (below_upper h) bound⟩
  · exact ⟨fun _ h => h, fun _ h out => False.elim (out h)⟩

/-- Exact first prefix of the full union, using bounded reads from each input.
The bound and the three lists are arbitrary. -/
theorem merge_prefix (d : Inputs) (n : Nat) (clip : Bool) :
    Prefix n d.all (d.keys n clip) :=
  (union_prefix (takeKeys_prefix _ _) (nominee_prefix d n)).restore (clip_safe d n clip)

/-- Even a name also nominated locally is fetched directly if present at
the source page snapshot. The prefix cannot reach beyond the clip. -/
theorem source_in_prefix (d : Inputs) (n : Nat) (clip : Bool)
    (included : k ∈ d.keys n clip) (live : k ∈ d.source) : k ∈ d.fetched n clip := by
  have scanned : k ∈ d.clipped n clip := by
    unfold Inputs.clipped
    split
    · rename_i full
      refine List.mem_filter.mpr ⟨live, decide_eq_true ?_⟩
      apply Classical.byContradiction
      intro outside
      have p := nominee_prefix d n
      have e : Earlier n k d.all := ⟨d.nominees n, fun _ h => List.mem_append.mpr (.inr (p.subset h)),
        p.nodup, full.2, fun _ h => Nat.lt_of_lt_of_le (below_upper h) (Nat.le_of_not_gt outside)⟩
      exact Nat.lt_irrefl k (((merge_prefix d n clip).before e).2 k included)
    · exact live
  apply Classical.byContradiction
  intro missed
  have prior := (takeKeys_prefix n (d.clipped n clip)).pruned.missing _ scanned missed
  have e : Earlier n k (d.fetched n clip ++ d.nominees n) :=
    prior.weaken fun _ h => List.mem_append.mpr (.inl h)
  exact Nat.lt_irrefl k (((takeKeys_prefix _ _).before e).2 k included)

def Inputs.rechecks (d : Inputs) (n : Nat) (clip : Bool) :=
  (d.keys n clip).filter (fun j => decide (j ∉ d.fetched n clip))

theorem recheck_iff (d : Inputs) (n : Nat) (clip : Bool) :
    k ∈ d.rechecks n clip ↔
      k ∈ d.keys n clip ∧ k ∈ d.nominees n ∧ k ∉ d.source := by
  simp only [Inputs.rechecks, List.mem_filter, decide_eq_true_eq]
  constructor
  · rintro ⟨selected, missing⟩
    have h : k ∈ d.fetched n clip ++ d.nominees n := (takeKeys_prefix _ _).subset selected
    exact ⟨selected, (List.mem_append.mp h).resolve_left missing,
      fun live => missing (source_in_prefix d n clip selected live)⟩
  · rintro ⟨selected, _, missing⟩
    refine ⟨selected, fun h => missing ?_⟩
    have src : k ∈ d.clipped n clip := (takeKeys_prefix _ _).subset h
    unfold Inputs.clipped at src
    split at src
    · exact (List.mem_filter.mp src).1
    · exact src

/-! ## A fresh page and its atomic checkpoint -/

def remaining (c : Cursor) (xs : List Nat) :=
  xs.filter (fun j => decide (c.pos ≤ j ∧ j < c.top))

def Inputs.after (d : Inputs) (c : Cursor) : Inputs :=
  ⟨remaining c d.source, remaining c d.inventory, remaining c d.revisits, remaining c d.sink⟩

theorem remaining_keys (d : Inputs) (c : Cursor) :
    k ∈ (d.after c).all ↔ k ∈ d.all ∧ c.pos ≤ k ∧ k < c.top := by
  simp only [Inputs.after, Inputs.all, Inputs.names, remaining, List.mem_filter,
    List.mem_append, decide_eq_true_eq, or_and_right]

/-- `payload` supplies the page values for the source keys actually fetched.
A subsequent primary lookup for a nominee can instead return a newly live
value, a confirmed absence (`some none`) or unknown (`none`). -/
structure Acquisition where
  inputs : Inputs
  extra : Nat
  clip : Bool
  payload : Nat → Nat
  lookup : Nat → Option Value
  order : Nat

def Acquisition.limit (a : Acquisition) := a.extra + 1

def Acquisition.page (a : Acquisition) (c : Cursor) :=
  (a.inputs.after c).keys a.limit a.clip

def Acquisition.cut (a : Acquisition) (c : Cursor) : Cursor :=
  ⟨if a.page c = [] then c.top else upper (a.page c), c.top⟩

theorem page_progress (a : Acquisition) (c : Cursor) (more : c.pos < c.top) :
    Page c (a.cut c) := by
  have inside : ∀ j, j ∈ a.page c → c.pos ≤ j ∧ j < c.top :=
    fun _ h => ((remaining_keys _ _).mp ((merge_prefix _ _ _).subset h)).2
  simp only [Acquisition.cut, Page]
  split
  · exact ⟨more, Nat.le_refl _, trivial⟩
  · rename_i someKeys
    obtain ⟨j, hj⟩ := List.exists_mem_of_ne_nil _ someKeys
    exact ⟨Nat.lt_of_le_of_lt (inside j hj).1 (below_upper hj),
      upper_le fun i hi => (inside i hi).2, trivial⟩

/-- Any current input key not selected remains on the unprocessed side of
the new cursor. A later page starts there, even if other inputs changed. -/
theorem no_tail_loss (a : Acquisition) (c : Cursor) (present : k ∈ a.inputs.all)
    (lo : c.pos ≤ k) (hi : k < c.top) (missed : k ∉ a.page c) :
    (a.cut c).pos ≤ k := by
  have p : Prefix a.limit (a.inputs.after c).all (a.page c) := merge_prefix _ _ _
  obtain ⟨full, earlier⟩ := p.omitted k ((remaining_keys _ _).mpr ⟨present, lo, hi⟩) missed
  have nonempty : a.page c ≠ [] := by
    intro empty
    simp [empty, Acquisition.limit] at full
  simp only [Acquisition.cut, nonempty, ↓reduceIte]
  exact upper_le earlier

theorem crossed_key (a : Acquisition) (c : Cursor) (present : k ∈ a.inputs.all)
    (lo : c.pos ≤ k) (hi : k < (a.cut c).pos) : k ∈ a.page c := by
  have top : (a.cut c).pos ≤ c.top := by
    unfold Acquisition.cut
    split
    · exact Nat.le_refl _
    · exact upper_le fun _ h =>
        ((remaining_keys _ _).mp ((merge_prefix _ _ _).subset h)).2.2
  exact Classical.byContradiction fun miss =>
    Nat.not_le.mpr hi (no_tail_loss a c present lo (Nat.lt_of_lt_of_le hi top) miss)

def Acquisition.points (a : Acquisition) (c : Cursor) :=
  (a.inputs.after c).rechecks a.limit a.clip

def Acquisition.answer (a : Acquisition) (c : Cursor) (j : Nat) : Option Value :=
  if j ∈ a.points c then a.lookup j
  else if j ∈ (a.inputs.after c).fetched a.limit a.clip then some (some (a.payload j)) else none

theorem source_or_lookup (a : Acquisition) (c : Cursor) (included : k ∈ a.page c) :
    (k ∈ (a.inputs.after c).fetched a.limit a.clip ∧
      a.answer c k = some (some (a.payload k))) ∨
    (k ∈ (a.inputs.after c).nominees a.limit ∧ k ∉ a.inputs.source ∧
      k ∈ a.points c ∧ a.answer c k = a.lookup k) := by
  by_cases fromPage : k ∈ (a.inputs.after c).fetched a.limit a.clip
  · left
    exact ⟨fromPage, by simp [Acquisition.answer, Acquisition.points, Inputs.rechecks, fromPage]⟩
  · have point : k ∈ a.points c :=
      List.mem_filter.mpr ⟨included, decide_eq_true fromPage⟩
    obtain ⟨_, nominated, absent⟩ := (recheck_iff _ _ _).mp point
    have inside := ((remaining_keys _ _).mp ((merge_prefix _ _ _).subset included)).2
    exact .inr ⟨nominated, fun h => absent (List.mem_filter.mpr ⟨h, decide_eq_true inside⟩),
      point, by simp [Acquisition.answer, point]⟩

def Acquisition.complete (a : Acquisition) (c : Cursor) :=
  (a.page c).all (fun j => (a.answer c j).isSome)

theorem answer_known (a : Acquisition) (c : Cursor) (ok : a.complete c = true)
    (h : k ∈ a.page c) : ∃ x, a.answer c k = some x :=
  Option.isSome_iff_exists.mp (List.all_eq_true.mp ok k h)

/-! ## The durable projection onto a route and one key

`confirmed` records the evidence in the proof history, not an extra physical
receipt per key. A matching response needs the same effect evidence as in
`Run.evidence`. A cursor at its top can drain without erasing the successor.
The successor represents authorized recovery of the full scope, independent
of any explicit request. Only opening that recovery consumes the flag.
-/

structure State where
  cell : Cell
  cursor : Cursor
  successor : Bool
  confirmed : Option Packet
  deriving DecidableEq

def start (s : State) (d : Inputs) : State :=
  {s with cursor := ⟨0, upper d.all⟩, successor := false}

/-- Current local records in the acquisition. This is a representation
condition on the unpaged inputs, including at opening. It makes no demand
about which keys the merge must return or about any future observation. -/
def LocalRecords (k : Nat) (s : State) (d : Inputs) : Prop :=
  (∀ x, s.cell.base = some (some x) → k ∈ d.inventory) ∧
  (s.cell.revisit = true → k ∈ d.revisits)

theorem retained_name {s : State} {d : Inputs} (localData : LocalRecords k s d)
    (h : (∃ x, s.cell.base = some (some x)) ∨ s.cell.revisit = true) : k ∈ d.all := by
  apply List.mem_append.mpr
  right
  apply List.mem_append.mpr
  left
  apply List.mem_append.mpr
  exact h.imp (fun ⟨x, hx⟩ => localData.1 x hx) localData.2

def commit (mirror : Bool) (k : Nat) (s : State) (a : Acquisition) : State :=
  if a.complete s.cursor then
    let next := {s with cursor := a.cut s.cursor}
    if k ∈ a.page s.cursor then
      match a.answer s.cursor k with
      | some x => {next with cell := install s.cell mirror .recover ⟨a.order, x⟩}
      | none => s
    else next
  else s

theorem unknown_retains_page (mirror : Bool) (k j : Nat) (s : State) (a : Acquisition)
    (requested : j ∈ a.points s.cursor) (unknown : a.lookup j = none) :
    commit mirror k s a = s := by
  have selected : j ∈ a.page s.cursor := ((recheck_iff _ _ _).mp requested).1
  have failed : a.complete s.cursor ≠ true := by
    intro ok
    obtain ⟨x, eq⟩ := answer_known a _ ok selected
    simp [Acquisition.answer, requested, unknown] at eq
  simp [commit, failed]

/-- The fresh obligation or exclusion and the cursor move together. Even
a nominee past the source and sink extrema is rechecked. -/
theorem crossing_installs (mirror : Bool) (k : Nat) (s : State) (a : Acquisition)
    (localData : LocalRecords k s a.inputs)
    (retained : (∃ x, s.cell.base = some (some x)) ∨ s.cell.revisit = true)
    (lo : s.cursor.pos ≤ k) (hi : k < (commit mirror k s a).cursor.pos) :
    ∃ x, k ∈ a.page s.cursor ∧ a.answer s.cursor k = some x ∧
      commit mirror k s a = {s with
        cursor := a.cut s.cursor
        cell := install s.cell mirror .recover ⟨a.order, x⟩} := by
  have complete : a.complete s.cursor = true := by
    apply Classical.byContradiction
    intro failed
    simp [commit, failed] at hi
    omega
  by_cases selected : k ∈ a.page s.cursor
  · obtain ⟨x, known⟩ := answer_known a _ complete selected
    exact ⟨x, selected, known, by simp [commit, complete, selected, known]⟩
  · simp [commit, complete, selected] at hi
    exact False.elim (selected (crossed_key _ _ (retained_name localData retained) lo hi))

theorem forced_transfer (s : Cell) (mirror : Bool) (p : Packet) (eq : Compare) (q : Packet) :
    let t := install s mirror .recover p
    t.base = s.base ∧ t.latest = p ∧ t.flight = s.flight ∧ t.reread = false ∧
    t.pending = actionable mirror p.value ∧
    (s.revisit = true ∨ s.base ≠ some p.value →
      t.revisit = true ∧ follow eq t mirror q = install t mirror .follow q) := by
  simp [install, follow, CanSkip]
  rintro (h | h) <;> simp [h]

theorem absent_recheck (k : Nat) (s : State) (a : Acquisition) (x : Nat)
    (localData : LocalRecords k s a.inputs) (live : s.cell.base = some (some x))
    (missing : k ∉ a.inputs.source) (absent : a.lookup k = some none)
    (mirror : Bool) (lo : s.cursor.pos ≤ k) (hi : k < (commit mirror k s a).cursor.pos) :
    let u := (commit mirror k s a).cell
    k ∈ a.points s.cursor ∧ u.base = s.cell.base ∧ u.revisit = true ∧
    u.latest.value = none ∧ u.pending = mirror ∧ u.flight = s.cell.flight ∧
    ∀ eq order, (follow eq u mirror ⟨order, some x⟩).pending = true := by
  obtain ⟨v, selected, answer, installed⟩ :=
    crossing_installs mirror k s a localData (.inl ⟨x, live⟩) lo hi
  rcases source_or_lookup _ _ selected with ⟨fetched, _⟩ | ⟨_, _, point, looked⟩
  · have clip : k ∈ (a.inputs.after s.cursor).clipped a.limit a.clip :=
      (takeKeys_prefix _ _).subset fetched
    unfold Inputs.clipped at clip
    have present : k ∈ (a.inputs.after s.cursor).source := by
      split at clip
      · exact (List.mem_filter.mp clip).1
      · exact clip
    exact False.elim (missing (List.mem_filter.mp present).1)
  · have eq := Option.some.inj (answer.symm.trans (looked.trans absent))
    subst v
    simp [installed, point, install, live, actionable, follow, CanSkip]

/-! ## Interleaved admissions, overflow, restart and retirement -/

def overflow (m : Bool) (s : State) : State :=
  {s with successor := true, cell := advance m s.cell .overflow}

def ordinary (m : Bool) (s : State) (p : Packet) (defer : Bool) : State :=
  let updated := {s with cell := install s.cell m .follow p}
  if defer then overflow m updated else updated

def confirm (m : Bool) (s : State) (p : Packet) : State :=
  {s with
    cell := advance m s.cell (.receipt p)
    confirmed := if s.cell.flight = some p ∧ s.cell.latest = p then some p else s.confirmed}

/-- A small local projection for an already eligible pair. Each constructor
is one atomic change. Opens and successful pages read the current local records.
The inputs from other keys, the source and the reader can change at every step.
A pause includes a crash, an unknown read, a rejected transaction and a drain.
Only matching responses can record evidence, under the receipt contract. -/
inductive Step (m : Bool) (k : Nat) (s : State) : State → Prop where
  | pause (reason : Pause) :
      Step m k s {s with cell := advance m s.cell (.pause reason)}
  | suppress (eq : Compare) (x : Value) (can : CanSkip eq s.cell x) : Step m k s s
  | observe (p : Packet) (fresh : s.cell.latest.order < p.order) (defer : Bool) :
      Step m k s (ordinary m s p defer)
  | target (p : Packet) (fresh : s.cell.latest.order < p.order) (accepted : Nat) :
      Step m k s {s with cell := install s.cell m (.forced accepted) p}
  | coarsen : Step m k s (overflow m s)
  | openPass (d : Inputs) (closed : s.cursor.pos = s.cursor.top)
      (records : LocalRecords k s d) : Step m k s (start s d)
  | page (a : Acquisition) (more : s.cursor.pos < s.cursor.top)
      (records : LocalRecords k s a.inputs)
      (fresh : a.complete s.cursor = true → k ∈ a.page s.cursor → s.cell.latest.order < a.order) :
      Step m k s (commit m k s a)
  | protect : Step m k s {s with cell := advance m s.cell .protect}
  | dispatch (ready : Ready s.cell) : Step m k s {s with cell := advance m s.cell .dispatch}
  | reply (p : Packet) : Step m k s (confirm m s p)
  | uncertain : Step m k s {s with cell := advance m s.cell .transfer, successor := true}

/-- An active cursor covers only its unprocessed suffix. A successor covers
even keys behind that cursor or above its old upper bound. -/
def Unfinished (k : Nat) (s : State) : Prop :=
  s.successor = true ∨ (s.cursor.pos ≤ k ∧ k < s.cursor.top)

def Accounted (k : Nat) (s : State) : Prop :=
  ∀ x, s.cell.base = some (some x) → s.cell.revisit = false →
    s.cell.latest.value = some x ∧
    ((s.cell.pending = true ∧ (s.cell.reread = true → Unfinished k s)) ∨
      s.cell.flight = some s.cell.latest ∨ s.confirmed = some s.cell.latest)

variable {m : Bool} {s t : State}

theorem seed_accounted (k : Nat) (b : Option Value) :
    Accounted k ⟨enroll b, ⟨0, 0⟩, false, none⟩ := by
  simp [Accounted, enroll]

theorem installed_accounted (k : Nat) (m : Bool) (s : State) (kind : Kind) (p : Packet) :
    Accounted k {s with cell := install s.cell m kind p} := by
  intro x live clean
  have value : p.value = some x := by
    cases kind <;> simp [install] at live clean
    · exact live
    · exact Option.some.inj (clean.2.symm.trans live)
    · exact Option.some.inj (clean.2.symm.trans live)
  exact ⟨value, .inl ⟨by simp [install, actionable, value], by simp [install]⟩⟩

theorem overflow_accounted (m : Bool) (h : Accounted k s) : Accounted k (overflow m s) := by
  intro x live clean
  obtain ⟨value, due | other⟩ := h x live clean
  · exact ⟨value, .inl ⟨due.1, fun _ => .inl rfl⟩⟩
  · exact ⟨value, .inr other⟩

theorem opening_accounted (h : Accounted k s) {d : Inputs}
    (localData : LocalRecords k s d) : Accounted k (start s d) := by
  intro x live clean
  obtain ⟨value, due | other⟩ := h x live clean
  · have member := retained_name localData (.inl ⟨x, live⟩)
    exact ⟨value, .inl ⟨due.1, fun _ => .inr ⟨Nat.zero_le _, below_upper member⟩⟩⟩
  · exact ⟨value, .inr other⟩

theorem commit_accounted (h : Accounted k s) (m : Bool) (a : Acquisition)
    (localData : LocalRecords k s a.inputs) : Accounted k (commit m k s a) := by
  unfold commit
  split
  · rename_i complete
    dsimp only
    split
    · rename_i included
      obtain ⟨x, known⟩ := answer_known _ _ complete included
      rw [known]
      exact installed_accounted k m {s with cursor := a.cut s.cursor} .recover ⟨a.order, x⟩
    · rename_i omitted
      intro x live clean
      obtain ⟨value, due | other⟩ := h x live clean
      · refine ⟨value, .inl ⟨due.1, ?_⟩⟩
        intro reread
        rcases due.2 reread with next | ⟨lo, hi⟩
        · exact .inl next
        · have member := retained_name localData (.inl ⟨x, live⟩)
          exact .inr ⟨no_tail_loss a _ member lo hi omitted, hi⟩
      · exact ⟨value, .inr other⟩
  · exact h

theorem receipt_accounted (h : Accounted k s) (m : Bool) (p : Packet) :
    Accounted k (confirm m s p) := by
  by_cases flying : s.cell.flight = some p
  · intro x live clean
    simp only [confirm, advance, flying, ↓reduceIte] at live clean ⊢
    obtain ⟨value, pending | current | past⟩ := h x live clean
    · exact ⟨value, .inl ⟨pending.1, pending.2⟩⟩
    · have same := Option.some.inj (current.symm.trans flying)
      exact ⟨value, .inr (.inr (by simp [same]))⟩
    · exact ⟨value, .inr (.inr (by simp [past]; exact Eq.symm))⟩
  · simpa [confirm, advance, flying] using h

theorem step_accounted (h : Accounted k s) (e : Step m k s t) : Accounted k t := by
  cases e with
  | observe p _ defer =>
    have saved := installed_accounted k m s .follow p
    cases defer
    · exact saved
    · exact overflow_accounted m saved
  | target p _ accepted => exact installed_accounted k m s (.forced accepted) p
  | coarsen => exact overflow_accounted m h
  | openPass _ _ records => exact opening_accounted h records
  | page a _ records _ => exact commit_accounted h m a records
  | protect => exact h
  | dispatch =>
    intro x live clean
    exact ⟨(h x live clean).1, .inr (.inl rfl)⟩
  | reply p => exact receipt_accounted h m p
  | uncertain => simp [Accounted, advance]
  | _ => exact h

theorem trace_accounted (states : Nat → State) (initial : Accounted k (states 0))
    (steps : ∀ i, Step m k (states i) (states (i+1))) (i : Nat) :
    Accounted k (states i) := by
  induction i with
  | zero => exact initial
  | succ i ih => exact step_accounted ih (steps i)

theorem suppress_accounted (h : Accounted k s) {eq : Compare} {x : Nat}
    (sound : ∀ y, eq y (some x) = true → y = some x) (allowed : CanSkip eq s.cell (some x)) :
    s.cell.latest.value = some x ∧
    ((s.cell.pending = true ∧ (s.cell.reread = true → Unfinished k s)) ∨
      s.cell.flight = some s.cell.latest ∨ s.confirmed = some s.cell.latest) := by
  obtain ⟨clean, y, base, matchValue⟩ := allowed
  exact h x (base.trans (congrArg some (sound y matchValue))) clean

/-! ## From service of a route to revalidation of a deferred baseline

The service condition names no key. While the route remains busy it must
eventually change its cursor or consume the successor. Repeated empty opens
are allowed. No bound on the number of pauses or on other traffic is needed.
-/

def Stationary (s t : State) : Prop :=
  t.cursor = s.cursor ∧ (s.successor = true → t.successor = true)

def Busy (s : State) : Prop := s.cursor.pos < s.cursor.top ∨ s.successor = true

def Fair (states : Nat → State) : Prop :=
  ∀ i, (∀ j, i ≤ j → Busy (states j)) →
    ∃ j, i ≤ j ∧ ¬ Stationary (states j) (states (j+1))

/-- A fresh observation installs a new obligation or a Preserve exclusion.
An ordinary change can instead replace the baseline and transfer work to the
successor in that very transaction. A deferred repeat of *the same value*
does not qualify as the resolution of a deferred comparison. -/
def Renewed (m : Bool) (x : Nat) (s t : State) : Prop :=
  (∃ kind p, s.cell.latest.order < p.order ∧ t.cell = install s.cell m kind p) ∨
  (∃ p : Packet, p.value ≠ some x ∧ s.cell.latest.order < p.order ∧
    t = ordinary m s p true)

def Progress (k : Nat) (s t : State) : Prop :=
  (Page s.cursor t.cursor ∧ (s.cursor.pos ≤ k → t.cursor.pos ≤ k) ∧
    (s.successor = true → t.successor = true)) ∨
  (Wrap s.cursor t.cursor ∧ k < t.cursor.top)

variable {x : Nat}

theorem until_renewal (e : Step m k s t) (live : s.cell.base = some (some x))
    (still : ¬ Renewed m x s t) :
    t.cell.base = some (some x) ∧ (Stationary s t ∨ Progress k s t) := by
  cases e with
  | observe p fresh defer =>
    cases defer
    · exact False.elim (still (.inl ⟨.follow, p, fresh, rfl⟩))
    · have same : p.value = some x :=
        Classical.byContradiction fun ne => still (.inr ⟨p, ne, fresh, rfl⟩)
      exact ⟨congrArg some same, .inl ⟨rfl, fun _ => rfl⟩⟩
  | target p fresh accepted => exact False.elim (still (.inl ⟨.forced accepted, p, fresh, rfl⟩))
  | coarsen | uncertain => exact ⟨live, .inl ⟨rfl, fun _ => rfl⟩⟩
  | openPass d closed records =>
    exact ⟨live, .inr (.inr ⟨⟨closed, rfl⟩, below_upper (retained_name records (.inl ⟨x, live⟩))⟩)⟩
  | page a more records fresh =>
    by_cases complete : a.complete s.cursor = true
    · by_cases selected : k ∈ a.page s.cursor
      · obtain ⟨v, known⟩ := answer_known a _ complete selected
        exact False.elim (still (.inl ⟨.recover, ⟨a.order, v⟩, fresh complete selected,
          by simp [commit, complete, selected, known]⟩))
      · have bound : s.cursor.pos ≤ k → (a.cut s.cursor).pos ≤ k := by
          intro lo
          apply Nat.le_of_not_gt
          intro hi
          exact selected (crossed_key a _ (retained_name records (.inl ⟨x, live⟩)) lo hi)
        simp only [commit, complete, selected, ↓reduceIte]
        exact ⟨live, .inr (.inl ⟨page_progress a _ more, bound, id⟩)⟩
    · simp only [commit, complete]
      exact ⟨live, .inl ⟨rfl, id⟩⟩
  | reply p =>
    refine ⟨?_, .inl ⟨rfl, id⟩⟩
    simp only [confirm, advance]
    split <;> exact live
  | _ => exact ⟨live, .inl ⟨rfl, id⟩⟩

theorem still_covered (step : Stationary s t ∨ Progress k s t)
    (valid : s.cursor.pos ≤ s.cursor.top) (owed : Unfinished k s) :
    t.cursor.pos ≤ t.cursor.top ∧ Unfinished k t := by
  rcases step with ⟨same, keep⟩ | ⟨⟨_, bound, top⟩, below, keep⟩ | ⟨⟨_, zero⟩, high⟩
  · rw [same]
    exact ⟨valid, owed.imp keep (by rw [same]; exact id)⟩
  · rw [top]
    exact ⟨bound, owed.imp keep (fun h => ⟨below h.1, by rw [top]; exact h.2⟩)⟩
  · rw [zero]
    exact ⟨Nat.zero_le _, .inr ⟨by rw [zero]; omega, high⟩⟩

/-- There must be a genuine advance from the current cursor, even if one
cannot distinguish an idle empty cursor from a wrap by its position alone. -/
theorem next_progress (states : Nat → State) (fair : Fair states)
    (busy : ∀ i, Busy (states i))
    (step : ∀ i, Stationary (states i) (states (i+1)) ∨ Progress k (states i) (states (i+1)))
    (i : Nat) :
    ∃ j, i ≤ j ∧ (states j).cursor = (states i).cursor ∧ Progress k (states j) (states (j+1)) := by
  apply Classical.byContradiction
  intro no
  have stuck : ∀ j, i ≤ j → (states j).cursor = (states i).cursor := by
    intro j ij
    induction ij with
    | refl => rfl
    | @step j ij ih =>
      rcases step j with quiet | move
      · exact quiet.1.trans ih
      · exact False.elim (no ⟨j, ij, ih, move⟩)
  obtain ⟨j, ij, changed⟩ := fair i (fun j _ => busy j)
  exact no ⟨j, ij, stuck _ ij, (step j).resolve_left changed⟩

/-- Starting at any cut with a live comparison in an unfinished recovery
scope, a fresh replacement, mismatch or ordinary change eventually follows.
New overflows on either side of the cursor and intact restarts may interleave.
The result is about local transfer. Dispatch and publication require separate
service, authorization and engine assumptions. -/
theorem deferred_live_renewed (states : Nat → State) (fair : Fair states)
    (steps : ∀ i, Step m k (states i) (states (i+1)))
    (valid : (states 0).cursor.pos ≤ (states 0).cursor.top)
    (live : (states 0).cell.base = some (some x)) (deferred : Unfinished k (states 0)) :
    ∃ i, (states i).cell.base = some (some x) ∧ Renewed m x (states i) (states (i+1)) := by
  apply Classical.byContradiction
  intro no
  have carries : ∀ i, (states i).cell.base = some (some x) ∧
      (states i).cursor.pos ≤ (states i).cursor.top ∧ Unfinished k (states i) := by
    intro i
    induction i with
    | zero => exact ⟨live, valid, deferred⟩
    | succ i ih =>
      obtain ⟨base, step⟩ := until_renewal (steps i) ih.1 (fun r => no ⟨i, ih.1, r⟩)
      exact ⟨base, still_covered step ih.2.1 ih.2.2⟩
  have step := fun i => (until_renewal (steps i) (carries i).1 (fun r => no ⟨i, (carries i).1, r⟩)).2
  have busy : ∀ i, Busy (states i) := by
    intro i
    rcases (carries i).2.2 with next | ⟨lo, hi⟩
    · exact .inr next
    · exact .inl (Nat.lt_of_le_of_lt lo hi)
  have next := next_progress states fair busy step
  let sweep : Sweep := {
    cur := fun i => (states i).cursor
    valid := fun i => (carries i).2.1
    step := fun i => (step i).imp And.left (fun h => h.imp And.left And.left)
    fair := by
      intro i
      obtain ⟨j, ij, _, move⟩ := next i
      exact ⟨j, ij, move.imp And.left And.left⟩
  }
  obtain ⟨i, _, closed, _⟩ := frozen_pass_ends sweep 0
  change (states i).cursor.pos = (states i).cursor.top at closed
  obtain ⟨j, _, same, ⟨page, _⟩ | ⟨wrap, high⟩⟩ := next i
  · rw [same] at page
    have := page.1
    have := page.2.1
    omega
  · obtain ⟨u, _, cross, low, past⟩ := frozen_pass_crosses sweep k (j+1)
      (show (states (j+1)).cursor.pos ≤ k by rw [wrap.2]; omega) high
    change Page (states u).cursor (states (u+1)).cursor at cross
    change (states u).cursor.pos ≤ k at low
    change k < (states (u+1)).cursor.pos at past
    rcases step u with ⟨eq, _⟩ | ⟨_, before, _⟩ | ⟨⟨_, zero⟩, _⟩
    · rw [eq] at past
      omega
    · exact Nat.not_le.mpr past (before low)
    · rw [zero] at past
      omega

/-- An unchanged live value now has concrete work. A different observation
either updates the ordinary baseline or leaves a revisit. Immediate overflow
of an ordinary change cannot lose the new recovery requirement. -/
theorem renewal_outcome (base : s.cell.base = some (some x)) (new : Renewed m x s t) :
    s.cell.latest.order < t.cell.latest.order ∧
    t.cell.flight = s.cell.flight ∧ t.cell.pending = actionable m t.cell.latest.value ∧
    (t.cell.latest.value = some x → t.cell.pending = true ∧ t.cell.reread = false) ∧
    (t.cell.latest.value ≠ some x →
      t.cell.revisit = true ∨ t.cell.base = some t.cell.latest.value) ∧
    (t.cell.reread = true → t.successor = true) := by
  rcases new with ⟨kind, p, fresh, eq⟩ | ⟨p, different, fresh, eq⟩
  · cases kind <;> simp [eq, install, fresh, base, actionable] <;> grind
  · simp [eq, ordinary, overflow, install, advance, fresh, different]

/-! ## Executions with a local tail, an unknown and an unchanged return -/

def tailData : Inputs := ⟨[3], [7], [], []⟩

def probe (point : Option Value) : Acquisition :=
  ⟨tailData, 0, true, fun _ => 1, fun _ => point, 3⟩

/-- Work for 7 arrives while a pass ending at 3 is still active. An older
packet has already left the Hub. The current value has never been sent. -/
def waiting (attempt : Option Packet) : Cell :=
  ⟨some (some 1), false, ⟨2, some 1⟩, true, false, true, attempt, false⟩

def delayed : State := ⟨waiting (some ⟨1, some 2⟩), ⟨0, 4⟩, true, none⟩
def drained : State := {delayed with cursor := ⟨4, 4⟩}
def replied : State := {drained with cell := waiting none}
def opened : State := ⟨waiting none, ⟨0, 8⟩, false, none⟩
def headDone : State := {opened with cursor := ⟨4, 8⟩}
def tailDone (m : Bool) : State :=
  ⟨⟨some (some 1), true, ⟨3, none⟩, m, false, false, none, false⟩, ⟨8, 8⟩, false, none⟩
def returned : State :=
  ⟨⟨some (some 1), false, ⟨4, some 1⟩, true, false, false, none, false⟩, ⟨8, 8⟩, false, none⟩

theorem deferred_insertion (m : Bool) :
    let past : State := ⟨enroll none, ⟨0, 4⟩, false, none⟩
    let first := ordinary m past ⟨1, some 2⟩ false
    let armed := {first with cell := advance m first.cell .protect}
    let sent := {armed with cell := advance m armed.cell .dispatch}
    Step m 7 past first ∧ Step m 7 first armed ∧ Step m 7 armed sent ∧
    delayed = ordinary m sent ⟨2, some 1⟩ true ∧ Step m 7 sent delayed := by
  cases m <;> exact ⟨.observe _ (by decide) _, .protect, .dispatch ⟨rfl, rfl, rfl, rfl⟩, rfl,
    .observe ⟨2, some 1⟩ (by decide) true⟩

def history (m : Bool) : Nat → State
  | 0 => delayed
  | 1 => drained
  | 2 => replied
  | 3 => replied
  | 4 => opened
  | 5 => headDone
  | 6 => headDone
  | 7 => tailDone m
  | _ + 8 => returned

theorem commit_head (m : Bool) (s : State)
    (pos : s.cursor.pos = 0) (top : s.cursor.top = 4 ∨ s.cursor.top = 8) :
    commit m 7 s (probe (some none)) = {s with cursor := ⟨4, s.cursor.top⟩} := by
  let a := probe (some none)
  have read : a.complete s.cursor = true ∧ 7 ∉ a.page s.cursor ∧
      a.cut s.cursor = ⟨4, s.cursor.top⟩ := by
    generalize s.cursor = c at *
    obtain ⟨p, u⟩ := c
    simp only at pos top
    subst p
    rcases top with rfl | rfl <;> decide
  change commit m 7 s a = _
  simp [commit, read.1, read.2.1, read.2.2]

theorem commit_tail (m : Bool) :
    commit m 7 headDone (probe (some none)) = tailDone m := by
  let a := probe (some none)
  have read : a.complete headDone.cursor = true ∧ 7 ∈ a.page headDone.cursor ∧
      a.cut headDone.cursor = ⟨8, 8⟩ ∧ a.answer headDone.cursor 7 = some none := by decide
  change commit m 7 headDone a = _
  simp only [commit, read.1, read.2.1, read.2.2.1, read.2.2.2, ↓reduceIte]
  cases m <;> rfl

theorem history_steps (m : Bool) (i : Nat) : Step m 7 (history m i) (history m (i+1)) := by
  match i with
  | 0 =>
    have e : Step m 7 delayed (commit m 7 delayed (probe (some none))) :=
      .page _ (by decide) ⟨fun _ _ => by decide, by decide⟩ (fun _ _ => by decide)
    rw [commit_head _ _ rfl (.inl rfl)] at e
    exact e
  | 1 => exact .reply ⟨1, some 2⟩
  | 2 => exact .pause .crash
  | 3 => exact .openPass tailData rfl ⟨fun _ _ => by decide, by cases m <;> decide⟩
  | 4 =>
    have e : Step m 7 opened (commit m 7 opened (probe (some none))) :=
      .page _ (by decide) ⟨fun _ _ => by decide, by decide⟩ (fun _ _ => by decide)
    rw [commit_head _ _ rfl (.inr rfl)] at e
    exact e
  | 5 =>
    have rollback := unknown_retains_page m 7 7 headDone (probe none) (by decide) rfl
    have e : Step m 7 headDone (commit m 7 headDone (probe none)) :=
      .page _ (by decide) ⟨fun _ _ => by decide, by decide⟩ (fun _ _ => by decide)
    rw [rollback] at e
    exact e
  | 6 =>
    have e : Step m 7 headDone (commit m 7 headDone (probe (some none))) :=
      .page _ (by decide) ⟨fun _ _ => by decide, by decide⟩ (fun _ _ => by decide)
    rw [commit_tail] at e
    exact e
  | 7 => cases m <;> exact .observe ⟨4, some 1⟩ (by decide) false
  | _ + 8 => exact .pause .idle

theorem history_fair (m : Bool) : Fair (history m) := by
  intro i busy
  have pending := busy (i+8) (by omega)
  change Busy returned at pending
  exact False.elim ((show ¬ Busy returned by unfold Busy; decide) pending)

theorem local_tail_witness (m : Bool) :
    (∀ i, Accounted 7 (history m i)) ∧
    (history m 2).successor = true ∧ (history m 2).cell.flight = none ∧
    (history m 4).cursor = ⟨0, 8⟩ ∧ (history m 6).cursor = ⟨4, 8⟩ ∧
    (history m 7).cell.revisit = true ∧ (history m 7).cell.pending = m ∧
    (history m 8).cell.pending = true ∧
    ∃ i, (history m i).cell.base = some (some 1) ∧
      Renewed m 1 (history m i) (history m (i+1)) := by
  have visit := deferred_live_renewed _ (history_fair m) (history_steps m)
    (x := 1) (Nat.zero_le _) rfl (.inl rfl)
  have initial : Accounted 7 (history m 0) := by
    intro x base _
    have eq : 1 = x := Option.some.inj (Option.some.inj base)
    exact ⟨congrArg some eq, .inl ⟨rfl, fun _ => .inl rfl⟩⟩
  exact ⟨trace_accounted _ initial (history_steps m), rfl, rfl, rfl, rfl, rfl, rfl, rfl, visit⟩

/-- Both limits bind. Two inputs nominate 7, 8 is a private revisit and
the first source row past the clip is still eligible on the next page.
The point recheck of 7 happens to find a live row. -/
theorem interior_witness :
    let d : Inputs := ⟨[3, 9, 12], [7, 15], [8], [7, 10]⟩
    let a : Acquisition := ⟨d, 1, true, fun _ => 1, fun _ => some (some 4), 5⟩
    d.nominees 2 = [7, 8] ∧ d.fetched 2 true = [3] ∧
    a.page ⟨0, 16⟩ = [3, 7] ∧ a.points ⟨0, 16⟩ = [7] ∧
    a.answer ⟨0, 16⟩ 7 = some (some 4) ∧ a.cut ⟨0, 16⟩ = ⟨8, 16⟩ ∧
    a.page ⟨8, 16⟩ = [8, 9] := by
  decide

/-! ## Per-profile projection independence and Drain-until exclusions -/

/-- Distinct projection groups keep independent baselines. Updating group `p`
leaves every route in any other group `q ≠ p` untouched. -/
theorem profile_update_independent {P : Type} [DecidableEq P]
    (groups : P → State) (p q : P) (next : State) (ne : q ≠ p) :
    (fun g => if g = p then next else groups g) q = groups q := by
  simp [ne]

/-- Applying any valid `Coverage.Step` to projection group `p` preserves
`Accounted` across all projection groups simultaneously. -/
theorem profile_step_accounted {P : Type} [DecidableEq P]
    (groups : P → State) (p : P) (next : State) (k : Nat)
    (allAcc : ∀ g, Accounted k (groups g))
    (stepP : Step m k (groups p) next) :
    ∀ g, Accounted k (if g = p then next else groups g) := by
  intro g
  split
  · exact step_accounted (allAcc p) stepP
  · exact allAcc g

/-- During `Stage::Drain { until }`, ordinary batches admitted after `until`
(`ord > until`) must not increment the active task's exclusion count. -/
def bumpExcluded (untilOrd : Option Nat) (slotOrd excluded : Nat) : Nat :=
  match untilOrd with
  | some u => if slotOrd ≤ u then excluded + 1 else excluded
  | none => excluded

theorem trailing_batch_no_exclude {u ord excluded : Nat} (after : u < ord) :
    bumpExcluded (some u) ord excluded = excluded := by
  simp [bumpExcluded, Nat.not_le.mpr after]

theorem drain_none_no_exclude (ord excluded : Nat) :
    bumpExcluded none ord excluded = excluded := rfl

end ZeroCDC.ReadOnly.Coverage
