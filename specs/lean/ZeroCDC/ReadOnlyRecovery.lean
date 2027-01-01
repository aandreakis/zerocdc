import ZeroCDC.ReadOnlyOrdering

/-!
# Per-route recovery from authoritative reads with no source-log access

The transition system projects a table transaction onto an arbitrary enrolled
route and key. One timeline contains local admissions, remote events and stutters.
Pass cursors, independent route obligations and a protected service slot are
separate. The rank of a key is its position in the strict input order.
-/

namespace ZeroCDC.ReadOnly

/-! ## Frozen page progress -/

structure Cursor where
  pos : Nat
  top : Nat
  deriving DecidableEq

def Page (a b : Cursor) : Prop :=
  a.pos < b.pos ∧ b.pos ≤ a.top ∧ b.top = a.top

def Wrap (a b : Cursor) : Prop := a.pos = a.top ∧ b.pos = 0

def Move (a b : Cursor) : Prop := Page a b ∨ Wrap a b

/-- Only successful durable page commits move this cursor. An empty pass can
wrap to another empty pass. No lower bound on the rate is required. -/
structure Sweep where
  cur : Nat → Cursor
  valid : ∀ i, (cur i).pos ≤ (cur i).top
  step : ∀ i, cur (i+1) = cur i ∨ Move (cur i) (cur (i+1))
  fair : ∀ n, ∃ i, n ≤ i ∧ Move (cur i) (cur (i+1))

def Cross (s : Sweep) (k i : Nat) : Prop :=
  Page (s.cur i) (s.cur (i+1)) ∧ (s.cur i).pos ≤ k ∧ k < (s.cur (i+1)).pos

/-- Endpoints need cover the rank only on newly opened passes after the cut.
This permits both a tail insertion and an insertion behind the current cursor. -/
def InScope (s : Sweep) (k n : Nat) : Prop :=
  ∀ t, n ≤ t → Wrap (s.cur t) (s.cur (t+1)) → k < (s.cur (t+1)).top

theorem sweep_move (s : Sweep) (n : Nat) :
    ∃ t, n ≤ t ∧ s.cur t = s.cur n ∧ Move (s.cur t) (s.cur (t+1)) := by
  apply Classical.byContradiction
  intro no
  have stuck : ∀ t, n ≤ t → s.cur t = s.cur n := by
    intro t nt
    induction nt with
    | refl => rfl
    | @step i ni ih =>
      rcases s.step i with st | mv
      · exact st.trans ih
      · exact False.elim (no ⟨i, ni, ih, mv⟩)
  obtain ⟨t, nt, mv⟩ := s.fair n
  exact no ⟨t, nt, stuck t nt, mv⟩

theorem frozen_pass_ends (s : Sweep) (n : Nat) :
    ∃ t, n ≤ t ∧ Wrap (s.cur t) (s.cur (t+1)) := by
  suffices ∀ fuel i, (s.cur i).top - (s.cur i).pos ≤ fuel →
      ∃ t, i ≤ t ∧ Wrap (s.cur t) (s.cur (t+1)) from this _ n (Nat.le_refl _)
  intro fuel
  induction fuel with
  | zero =>
    intro i hi
    obtain ⟨t, it, eq, mv | wrap⟩ := sweep_move s i
    · rw [eq] at mv
      obtain ⟨_, _, _⟩ := mv
      omega
    · exact ⟨t, it, wrap⟩
  | succ f ih =>
    intro i hi
    obtain ⟨t, it, eq, mv | wrap⟩ := sweep_move s i
    · rw [eq] at mv
      obtain ⟨_, _, _⟩ := mv
      obtain ⟨u, tu, h⟩ := ih (t+1) (by omega)
      exact ⟨u, by omega, h⟩
    · exact ⟨t, it, wrap⟩

theorem frozen_pass_crosses (s : Sweep) (k n : Nat)
    (low : (s.cur n).pos ≤ k) (high : k < (s.cur n).top) :
    ∃ t, n ≤ t ∧ Cross s k t := by
  suffices ∀ fuel i, k - (s.cur i).pos ≤ fuel → (s.cur i).pos ≤ k →
      k < (s.cur i).top → ∃ t, i ≤ t ∧ Cross s k t from this _ n (Nat.le_refl _) low high
  intro fuel
  induction fuel with
  | zero =>
    intro i f lo hi
    obtain ⟨t, it, eq, mv | wrap⟩ := sweep_move s i
    · rw [← eq] at lo f
      exact ⟨t, it, mv, lo, by have := mv.1; omega⟩
    · rw [eq] at wrap
      have := wrap.1
      omega
  | succ f ih =>
    intro i fi lo hi
    obtain ⟨t, it, eq, mv | wrap⟩ := sweep_move s i
    · rw [← eq] at lo fi hi
      by_cases last : k < (s.cur (t+1)).pos
      · exact ⟨t, it, mv, lo, last⟩
      obtain ⟨_, _, _⟩ := mv
      obtain ⟨u, tu, h⟩ := ih (t+1) (by omega) (by omega) (by omega)
      exact ⟨u, by omega, h⟩
    · rw [eq] at wrap
      have := wrap.1
      omega

theorem recurring_crossing {s : Sweep} {k n : Nat} (scope : InScope s k n) (start : Nat) :
    ∃ t, start ≤ t ∧ Cross s k t := by
  obtain ⟨i, hi, wrap⟩ := frozen_pass_ends s (max start n)
  obtain ⟨t, it, h⟩ := frozen_pass_crosses s k (i+1)
    (by rw [wrap.2]; omega) (scope i (by omega) wrap)
  exact ⟨t, by omega, h⟩

/-! ## Independently bounded, ordinary Follow obligations -/

inductive Bucket where
  | exactKeys (keys : List Nat)
  | scope
  deriving DecidableEq

def Contains (owned : Nat → Prop) (k : Nat) : Bucket → Prop
  | .exactKeys keys => k ∈ keys
  | .scope => owned k

def Bounded (cap : Nat) : Bucket → Prop
  | .exactKeys keys => keys.length ≤ cap
  | .scope => True

def insertKey (cap key : Nat) : Bucket → Bucket
  | .scope => .scope
  | .exactKeys keys =>
    if key ∈ keys then .exactKeys keys
    else if keys.length < cap then .exactKeys (key :: keys) else .scope

theorem insert_bounded {cap key : Nat} {b : Bucket} (h : Bounded cap b) :
    Bounded cap (insertKey cap key b) := by
  cases b with
  | scope => trivial
  | exactKeys keys =>
    simp only [insertKey]
    split
    · exact h
    split
    · simp [Bounded]; omega
    · trivial

theorem insert_refines {owned : Nat → Prop} {k x cap : Nat} {b : Bucket}
    (scope : owned k) (need : k = x ∨ Contains owned k b) :
    Contains owned k (insertKey cap x b) := by
  cases b with
  | scope => exact scope
  | exactKeys keys =>
    simp only [insertKey]
    split
    · rcases need with eq | mem
      · rw [eq]; assumption
      · exact mem
    split
    · simpa [Contains] using need
    · exact scope

structure Generations where
  active : Bucket
  successor : Bucket

def Owed (owned : Nat → Prop) (k : Nat) (q : Generations) : Prop :=
  Contains owned k q.active ∨ Contains owned k q.successor

def enqueue (q : Generations) (cap x : Nat) : Generations :=
  {q with successor := insertKey cap x q.successor}

def rotate (q : Generations) : Generations := ⟨q.successor, .exactKeys []⟩

theorem enqueue_preserves {owned : Nat → Prop} {k x : Nat} {q : Generations}
    (cap : Nat) (scope : owned k) (h : k = x ∨ Owed owned k q) :
    Owed owned k (enqueue q cap x) := by
  rcases h with h | h | h
  · exact Or.inr (insert_refines scope (.inl h))
  · exact Or.inl h
  · exact Or.inr (insert_refines scope (.inr h))

theorem completing_generation_preserves {owned done : Nat → Prop} {k : Nat} {q : Generations}
    (h : Owed owned k q) (transferred : ∀ j, Contains owned j q.active → done j) :
    done k ∨ Owed owned k (rotate q) :=
  h.elim (fun a => Or.inl (transferred k a)) (fun b => Or.inr (Or.inl b))

def enqueueRoute (q : Nat → Generations) (r cap x : Nat) (i : Nat) : Generations :=
  if i = r then enqueue (q i) cap x else q i

theorem independent_routes (q : Nat → Generations) (r cap x : Nat)
    (owned : Nat → Nat → Prop) (k i : Nat) (scope : owned i k)
    (h : Owed (owned i) k (q i) ∨ (i = r ∧ k = x)) :
    Owed (owned i) k (enqueueRoute q r cap x i) := by
  unfold enqueueRoute
  split
  · exact enqueue_preserves cap scope (h.elim Or.inr (fun a => Or.inl a.2))
  · rename_i ne
    exact h.resolve_right (fun a => ne a.1)

/-! ## Four-tier bounded obligations (none, keys, range, all) -/

inductive Obligation where
  | none
  | keys (ks : List Nat)
  | range (lo hi : Nat)
  | all
  deriving DecidableEq

def Obligation.contains (owned : Nat → Prop) (k : Nat) : Obligation → Prop
  | .none => False
  | .keys ks => k ∈ ks
  | .range lo hi => lo ≤ k ∧ k ≤ hi ∧ owned k
  | .all => owned k

def Obligation.bounded (cap : Nat) : Obligation → Prop
  | .keys ks => ks.length ≤ cap
  | _ => True

def Obligation.span : List Nat → Obligation
  | [] => .none
  | k :: ks => .range (ks.foldl Nat.min k) (ks.foldl Nat.max k)

theorem fold_min_le (k : Nat) (ks : List Nat) : ks.foldl Nat.min k ≤ k := by
  induction ks generalizing k with
  | nil => exact Nat.le_refl k
  | cons a as ih =>
    simp only [List.foldl_cons]
    exact Nat.le_trans (ih (Nat.min k a)) (Nat.min_le_left k a)

theorem fold_min_le_mem (k x : Nat) (ks : List Nat) (h : x ∈ ks) :
    ks.foldl Nat.min k ≤ x := by
  induction ks generalizing k with
  | nil => cases h
  | cons a as ih =>
    simp only [List.foldl_cons]
    rcases List.mem_cons.mp h with rfl | hmem
    · exact Nat.le_trans (fold_min_le (Nat.min k x) as) (Nat.min_le_right k x)
    · exact ih (Nat.min k a) hmem

theorem le_fold_max (k : Nat) (ks : List Nat) : k ≤ ks.foldl Nat.max k := by
  induction ks generalizing k with
  | nil => exact Nat.le_refl k
  | cons a as ih =>
    simp only [List.foldl_cons]
    exact Nat.le_trans (Nat.le_max_left k a) (ih (Nat.max k a))

theorem mem_le_fold_max (k x : Nat) (ks : List Nat) (h : x ∈ ks) :
    x ≤ ks.foldl Nat.max k := by
  induction ks generalizing k with
  | nil => cases h
  | cons a as ih =>
    simp only [List.foldl_cons]
    rcases List.mem_cons.mp h with rfl | hmem
    · exact Nat.le_trans (Nat.le_max_right k x) (le_fold_max (Nat.max k x) as)
    · exact ih (Nat.max k a) hmem

theorem span_refines {owned : Nat → Prop} {k : Nat} {ks : List Nat}
    (scope : owned k) (h : k ∈ ks) :
    (Obligation.span ks).contains owned k := by
  cases ks with
  | nil => cases h
  | cons a as =>
    simp only [Obligation.span, Obligation.contains]
    refine ⟨?_, ?_, scope⟩
    · rcases List.mem_cons.mp h with rfl | hmem
      · exact fold_min_le k as
      · exact fold_min_le_mem a k as hmem
    · rcases List.mem_cons.mp h with rfl | hmem
      · exact le_fold_max k as
      · exact mem_le_fold_max a k as hmem

def Obligation.insertKey (cap key : Nat) : Obligation → Obligation
  | .none => if 0 < cap then .keys [key] else .range key key
  | .keys ks =>
    if key ∈ ks then .keys ks
    else if ks.length < cap then .keys (key :: ks)
    else Obligation.span (key :: ks)
  | .range lo hi => .range (Nat.min lo key) (Nat.max hi key)
  | .all => .all

def Obligation.insertList (cap : Nat) (xs : List Nat) (o : Obligation) : Obligation :=
  xs.foldr (Obligation.insertKey cap) o

def Obligation.merge (cap : Nat) : Obligation → Obligation → Obligation
  | .none, b => b
  | a, .none => a
  | .all, _ => .all
  | _, .all => .all
  | .keys xs, b => Obligation.insertList cap xs b
  | a, .keys ys => Obligation.insertList cap ys a
  | .range l1 h1, .range l2 h2 => .range (Nat.min l1 l2) (Nat.max h1 h2)

theorem obligation_insert_bounded {cap key : Nat} {o : Obligation} (h : o.bounded cap) :
    (o.insertKey cap key).bounded cap := by
  cases o with
  | none =>
    simp only [Obligation.insertKey]
    split <;> simp [Obligation.bounded] <;> omega
  | keys ks =>
    simp only [Obligation.insertKey]
    split
    · exact h
    split
    · simp only [Obligation.bounded, List.length_cons]; omega
    · simp [Obligation.span, Obligation.bounded]
  | range => trivial
  | all => trivial

theorem obligation_insert_refines {owned : Nat → Prop} {k x cap : Nat} {o : Obligation}
    (scope : owned k) (need : k = x ∨ o.contains owned k) :
    (o.insertKey cap x).contains owned k := by
  cases o with
  | none =>
    have eq : k = x := need.resolve_right (by simp [Obligation.contains])
    subst eq
    simp only [Obligation.insertKey]
    split <;> simp [Obligation.contains, scope]
  | keys ks =>
    simp only [Obligation.insertKey]
    split
    · rcases need with rfl | hm
      · assumption
      · exact hm
    split
    · rcases need with rfl | hm
      · exact List.mem_cons.mpr (.inl rfl)
      · exact List.mem_cons.mpr (.inr hm)
    · apply span_refines scope
      rcases need with rfl | hm
      · exact List.mem_cons.mpr (.inl rfl)
      · exact List.mem_cons.mpr (.inr hm)
  | range lo hi =>
    simp only [Obligation.insertKey, Obligation.contains] at need ⊢
    rcases need with rfl | ⟨hlo, hhi, _⟩
    · exact ⟨Nat.min_le_right lo k, Nat.le_max_right hi k, scope⟩
    · exact ⟨Nat.le_trans (Nat.min_le_left lo x) hlo, Nat.le_trans hhi (Nat.le_max_left hi x), scope⟩
  | all => exact scope

theorem obligation_insertList_bounded {cap : Nat} {xs : List Nat} {o : Obligation}
    (h : o.bounded cap) : (Obligation.insertList cap xs o).bounded cap := by
  induction xs with
  | nil => exact h
  | cons a as ih => exact obligation_insert_bounded ih

theorem obligation_insertList_refines {owned : Nat → Prop} {cap k : Nat}
    {xs : List Nat} {o : Obligation} (scope : owned k)
    (need : k ∈ xs ∨ o.contains owned k) :
    (Obligation.insertList cap xs o).contains owned k := by
  induction xs with
  | nil => exact need.resolve_left (by simp)
  | cons a as ih =>
    apply obligation_insert_refines scope
    rcases need with mem | base
    · rcases List.mem_cons.mp mem with rfl | rest
      · exact .inl rfl
      · exact .inr (ih (.inl rest))
    · exact .inr (ih (.inr base))

theorem obligation_merge_bounded {cap : Nat} {a b : Obligation}
    (ha : a.bounded cap) (hb : b.bounded cap) :
    (Obligation.merge cap a b).bounded cap := by
  cases a <;> cases b <;> simp only [Obligation.merge] <;>
    first
    | exact ha
    | exact hb
    | trivial
    | exact obligation_insertList_bounded hb
    | exact obligation_insertList_bounded ha

theorem obligation_merge_refines {owned : Nat → Prop} {cap k : Nat} {a b : Obligation}
    (scope : owned k) (need : a.contains owned k ∨ b.contains owned k) :
    (Obligation.merge cap a b).contains owned k := by
  cases a <;> cases b <;> simp only [Obligation.merge]
  · exact need.resolve_left (by simp [Obligation.contains])
  · exact need.resolve_left (by simp [Obligation.contains])
  · exact need.resolve_left (by simp [Obligation.contains])
  · exact need.resolve_left (by simp [Obligation.contains])
  · exact need.resolve_right (by simp [Obligation.contains])
  · exact obligation_insertList_refines scope need
  · exact obligation_insertList_refines scope need
  · exact scope
  · exact need.resolve_right (by simp [Obligation.contains])
  · exact obligation_insertList_refines scope need.symm
  · simp only [Obligation.contains] at need ⊢
    rcases need with ⟨l, h, _⟩ | ⟨l, h, _⟩
    · exact ⟨Nat.le_trans (Nat.min_le_left _ _) l, Nat.le_trans h (Nat.le_max_left _ _), scope⟩
    · exact ⟨Nat.le_trans (Nat.min_le_right _ _) l, Nat.le_trans h (Nat.le_max_right _ _), scope⟩
  · exact scope
  · exact scope
  · exact scope
  · exact scope
  · exact scope

structure ObligationPair where
  active : Obligation
  successor : Obligation

def owedObligation (owned : Nat → Prop) (k : Nat) (q : ObligationPair) : Prop :=
  q.active.contains owned k ∨ q.successor.contains owned k

theorem completing_obligation_preserves {owned done : Nat → Prop} {k : Nat}
    {q : ObligationPair} (h : owedObligation owned k q)
    (transferred : ∀ j, q.active.contains owned j → done j) :
    done k ∨ owedObligation owned k ⟨q.successor, .none⟩ :=
  h.elim (fun a => Or.inl (transferred k a)) (fun b => Or.inr (Or.inl b))

theorem independent_route_obligations (q : Nat → ObligationPair) (r cap x : Nat)
    (owned : Nat → Nat → Prop) (k i : Nat) (scope : owned i k)
    (h : owedObligation (owned i) k (q i) ∨ (i = r ∧ k = x)) :
    let next := fun j => if j = r then {q j with successor := (q j).successor.insertKey cap x} else q j
    owedObligation (owned i) k (next i) := by
  dsimp only
  split
  · rcases h with (act | succ) | ⟨_, eq⟩
    · exact .inl act
    · exact .inr (obligation_insert_refines scope (.inr succ))
    · exact .inr (obligation_insert_refines scope (.inl eq))
  · rename_i ne
    exact h.resolve_right (fun a => ne a.1)


/-! ## Admission, enrollment and a single protected slot -/

inductive Kind where
  | follow
  | forced (accepted : Nat)
  | recover
  deriving DecidableEq

structure Sample where
  kind : Kind
  opened : Nat
  value : Value
  deriving DecidableEq

def Timely (a : Sample) : Prop :=
  match a.kind with
  | .forced j => j < a.opened
  | _ => True

def actionable (mirror : Bool) (v : Value) : Bool := mirror || v.isSome

structure Cell where
  base : Option Value
  revisit : Bool
  latest : Packet
  pending : Bool
  armed : Bool
  reread : Bool
  flight : Option Packet
  uncertain : Bool
  deriving DecidableEq

/-- The first pass is still owed even when siblings already have a baseline. -/
def enroll (b : Option Value) : Cell :=
  ⟨b, true, ⟨0, none⟩, false, false, false, none, false⟩

/-- A targeted read can rely on agreement with a known baseline only when
no earlier revisit is outstanding. A missing comparison differs from evidence
of absence. An excluded absence cancels only unsent work. -/
def install (s : Cell) (mirror : Bool) (kind : Kind) (p : Packet) : Cell :=
  let ordinary := kind == .follow
  let need := actionable mirror p.value
  {s with
    base := if ordinary then some p.value else s.base
    revisit := !ordinary && (s.revisit || decide (s.base ≠ some p.value))
    latest := p
    pending := need
    armed := s.armed && need
    reread := false
    uncertain := false}

abbrev Compare := Value → Value → Bool

def CanSkip (eq : Compare) (s : Cell) (v : Value) : Prop :=
  s.revisit = false ∧ ∃ old, s.base = some old ∧ eq old v = true

/-- A decision over old state, applied to every enrolled route before advancing
the shared cursor. A comparison miss is always allowed to generate work. -/
noncomputable def follow (eq : Compare) (s : Cell) (m : Bool) (p : Packet) : Cell := by
  classical
  exact if CanSkip eq s p.value then s else install s m .follow p

abbrev Table := Nat → Option Cell

def join (t : Table) (r : Nat) (b : Option Value) : Table :=
  fun j => if r = j then some (enroll b) else t j

noncomputable def fanout (eq : Compare) (t : Table) (m : Nat → Bool)
    (p : Nat → Packet) : Table :=
  fun j => (t j).map (fun s => follow eq s (m j) (p j))

def targeted (t : Table) (m : Nat → Bool) (r accepted : Nat) (p : Packet) : Table :=
  fun j => if j = r then (t j).map (fun s => install s (m j) (.forced accepted) p) else t j

theorem immediate_enrollment (t : Table) (r : Nat) (b : Option Value) (eq : Compare)
    (m : Nat → Bool) (p : Nat → Packet) :
    fanout eq (join t r b) m p r = some (install (enroll b) (m r) .follow (p r)) := by
  simp [fanout, join, follow, CanSkip, enroll]

theorem every_eligible_route (t : Table) {r : Nat} {s : Cell} (h : t r = some s)
    (eq : Compare) (m : Nat → Bool) (p : Nat → Packet) :
    fanout eq t m p r = some (follow eq s (m r) (p r)) := by
  simp [fanout, h]

theorem targeted_sibling (t : Table) (m : Nat → Bool) (r j a : Nat) (p : Packet)
    (h : j ≠ r) : targeted t m r a p j = t j := by
  simp [targeted, h]

theorem targeted_revisit (s : Cell) (m : Bool) (a : Nat) (p q : Packet) (eq : Compare)
    (need : s.revisit = true ∨ s.base ≠ some p.value) :
    let u := install s m (.forced a) p
    u.base = s.base ∧ u.revisit = true ∧
    follow eq u m q = install u m .follow q := by
  rcases need with h | h <;> simp [follow, CanSkip, install, h]

theorem targeted_match (s : Cell) (m : Bool) (a : Nat) (p : Packet)
    (same : s.base = some p.value) :
    let u := install s m (.forced a) p
    u.base = s.base ∧ u.revisit = s.revisit ∧ u.latest = p ∧
      u.pending = actionable m p.value ∧ u.flight = s.flight := by
  simp [install, same]

inductive Pause where
  | crash
  | unknown
  | rejected
  | hold
  | otherKey
  | copyComplete
  | idle
  deriving DecidableEq

inductive Op where
  | pause (reason : Pause)
  | beginRead (kind : Kind)
  | record (a : Sample) (p : Packet)
  | suppress (a : Sample)
  | invalidate
  | overflow
  | protect
  | dispatch
  | transfer
  | retry (p : Packet)
  | receipt (p : Packet)
  deriving DecidableEq

def advance (mirror : Bool) (s : Cell) : Op → Cell
  | .record a p => install s mirror a.kind p
  | .invalidate => {s with base := none, revisit := true, reread := true}
  | .overflow => {s with reread := s.reread || !s.armed}
  | .protect => {s with armed := s.pending}
  | .dispatch => {s with pending := false, armed := false, flight := some s.latest}
  | .transfer => {s with
      flight := none
      uncertain := true
      revisit := true
      pending := (s.latest.order != 0) && actionable mirror s.latest.value
      reread := s.reread || !s.pending}
  | .receipt p => if s.flight = some p then {s with flight := none} else s
  | _ => s

theorem stale_response (s : Cell) (m : Bool) (p : Packet) (h : s.flight ≠ some p) :
    advance m s (.receipt p) = s := by simp [advance, h]

theorem successor_survives (s : Cell) (m : Bool) (old fresh : Packet) (a : Sample)
    (flight : s.flight = some old) (live : actionable m fresh.value = true) :
    let u := advance m s (.record a fresh)
    let v := advance m (advance m u (.pause .crash)) (.receipt old)
    u.flight = some old ∧ v.flight = none ∧ v.pending = true ∧ v.latest = fresh := by
  simp [advance, install, flight, live]

theorem rollback_disables_skip (s : Cell) (m : Bool) (eq : Compare) (x : Value) :
    let u := advance m (advance m s .invalidate) (.pause .crash)
    ¬ CanSkip eq u x ∧ u.reread = true ∧ u.flight = s.flight ∧ u.pending = s.pending := by
  simp [advance, CanSkip]

def ReadAt (op : Op) (a : Sample) : Prop :=
  (∃ p, op = .record a p) ∨ op = .suppress a

def Ready (s : Cell) : Prop :=
  s.pending = true ∧ s.armed = true ∧ s.reread = false ∧ s.flight = none

/-- These are current checks for this physical route, key, order and owner.
A positive grant cannot confer removal authority on a preserve binding. -/
structure Authority where
  readGrant : Nat → Kind → Prop
  recoveryScope : Nat → Prop
  bound : Nat → Packet → Prop
  granted : Nat → Packet → Prop
  safeScope : Nat → Packet → Prop
  spent : Nat → Nat
  limit : Nat → Nat
  durable : ∀ i, spent i ≤ spent (i+1)

def Authorized (a : Authority) (m : Bool) (t : Nat) (op : Op) (p : Packet) : Prop :=
  a.bound t p ∧ a.granted t p ∧ actionable m p.value = true ∧
    (p.value = none →
      a.safeScope t p ∧ a.spent (t+1) ≤ a.limit t ∧
      (op = .dispatch → a.spent t < a.spent (t+1)) ∧
      (op = .retry p → a.spent t = a.spent (t+1)))

def Attempt (s : Cell) (op : Op) (p : Packet) : Prop :=
  (op = .dispatch ∧ p = s.latest) ∨ op = .retry p

/-- A single route and key projection of the small steps. Engine premises are
explicit. No local step requires a future event, and no service appears here.
`source` is the deterministic projection of committed values. `read` imposes
serialization even on reads that will suppress. The order of a transaction
cannot be assigned to a snapshot opened before the previous transaction.
An effect can come long after the original send, even after local recovery. -/
structure Run where
  mirror : Bool
  compare : Compare
  grants : Authority
  reservations : Reservations
  delivery : Delivery
  source : Nat → Value
  cell : Nat → Cell
  op : Nat → Op
  initial : ∃ b, cell 0 = enroll b
  floor : (delivery.state 0).winner.order ≤ reservations.high 0
  step : ∀ t, cell (t+1) = advance mirror (cell t) (op t)
  read : ∀ t a, ReadAt (op t) a →
    a.opened < t ∧ op a.opened = .beginRead a.kind ∧ a.value = source a.opened ∧
    Timely a ∧ (∀ i b, i < t → ReadAt (op i) b → i < a.opened) ∧
    (∀ i, a.opened < i → i < t → op i ≠ .pause .crash ∧ op i ≠ .invalidate)
  selected : ∀ t a, ReadAt (op t) a → grants.readGrant a.opened a.kind
  transfer : ∀ t, op t = .transfer →
    grants.recoveryScope t ∧ (cell t).flight ≠ none
  record : ∀ t a p, op t = .record a p → Reserved reservations t p ∧ p.value = a.value
  skipped : ∀ t a, op t = .suppress a → a.kind = .follow ∧ CanSkip compare (cell t) a.value
  ready : ∀ t, op t = .dispatch → Ready (cell t)
  immutable : ∀ t p, op t = .retry p → (cell t).flight = some p
  current : ∀ t p i u a, Attempt (cell t) (op t) p → op i = .record a p →
    i < u → u < t → op u ≠ .invalidate
  authorized : ∀ t p, Attempt (cell t) (op t) p → Authorized grants mirror t (op t) p
  original : ∀ t p, delivery.event t = .apply p →
    ∃ i, i < t ∧ op i = .dispatch ∧ (cell i).latest = p
  evidence : ∀ t p, op t = .receipt p → (cell t).flight = some p →
    ∃ i, i < t ∧ delivery.event i = .apply p

theorem no_revoked_attempt (r : Run) {i : Nat} {p : Packet}
    (revoked : ¬ r.grants.granted i p) : ¬ Attempt (r.cell i) (r.op i) p :=
  fun h => revoked (r.authorized i p h).2.1

theorem every_removal_charged (r : Run) {i : Nat} {p : Packet}
    (send : r.op i = .dispatch) (latest : p = (r.cell i).latest) (absent : p.value = none) :
    r.mirror = true ∧ r.grants.safeScope i p ∧ r.grants.spent i < r.grants.spent (i+1) ∧
    r.grants.spent (i+1) ≤ r.grants.limit i := by
  have a := (r.authorized i p (Or.inl ⟨send, latest⟩)).2.2
  have h := a.2 absent
  exact ⟨by simpa [actionable, absent] using a.1, h.1, h.2.2.1 send, h.2.1⟩

theorem retry_removal_no_double_charge (r : Run) {i : Nat} {p : Packet}
    (retry : r.op i = .retry p) (absent : p.value = none) :
    r.mirror = true ∧ r.grants.safeScope i p ∧ r.grants.spent i = r.grants.spent (i+1) ∧
    r.grants.spent (i+1) ≤ r.grants.limit i := by
  have a := (r.authorized i p (Or.inr retry)).2.2
  have h := a.2 absent
  exact ⟨by simpa [actionable, absent] using a.1, h.1, h.2.2.2 retry, h.2.1⟩

def SoundComparisons (r : Run) : Prop :=
  ∀ i a x, r.op i = .suppress a → (r.cell i).base = some x →
    r.compare x a.value = true → x = a.value

theorem exact_sound (r : Run) (eq : r.compare = fun x y => decide (x = y)) :
    SoundComparisons r := by
  intro i a x _ _ h
  simpa [eq] using h

def FalseMatch (r : Run) (digest : Value → Nat) : Prop :=
  ∃ i a x, r.op i = .suppress a ∧ (r.cell i).base = some x ∧ x ≠ a.value ∧
    digest x = digest a.value

theorem fingerprint_sound (r : Run) (digest : Value → Nat)
    (eq : r.compare = fun x y => decide (digest x = digest y))
    (noCollision : ¬ FalseMatch r digest) : SoundComparisons r := by
  intro i a x e b h
  apply Classical.byContradiction
  intro ne
  exact noCollision ⟨i, a, x, e, b, ne, by simpa [eq] using h⟩


/-! ## Prefix invariants. History predicates are proof-only. -/

def Witnessed (r : Run) (t : Nat) (p : Packet) : Prop :=
  ∃ i a, i < t ∧ r.op i = .record a p

def Applied (r : Run) (t : Nat) (p : Packet) : Prop :=
  ∃ i, i < t ∧ r.delivery.event i = .apply p

theorem latest_step (r : Run) (t : Nat) :
    (r.cell (t+1)).latest = (r.cell t).latest ∨
    ∃ a, r.op t = .record a (r.cell (t+1)).latest := by
  rw [r.step]
  cases r.op t with
  | record a p => exact Or.inr ⟨a, rfl⟩
  | receipt p => left; simp only [advance]; split <;> rfl
  | _ => exact Or.inl rfl

theorem latest_origin (r : Run) (t : Nat) :
    Witnessed r t (r.cell t).latest ∨
      ((r.cell t).latest.order = 0 ∧ (r.cell t).pending = false ∧ (r.cell t).revisit = true) := by
  induction t with
  | zero =>
    obtain ⟨b, h⟩ := r.initial
    rw [h]
    exact Or.inr ⟨rfl, rfl, rfl⟩
  | succ t ih =>
    rcases latest_step r t with same | ⟨a, h⟩
    · rw [same]
      rcases ih with ⟨i, a, hi, h⟩ | ⟨zero, off, seed⟩
      · exact Or.inl ⟨i, a, by omega, h⟩
      right
      refine ⟨zero, ?_⟩
      cases e : r.op t with
      | record a p =>
        have hp := reserved_above (r.record t a p e).1
        rw [r.step, e] at same
        change p = _ at same
        rw [same, zero] at hp
        omega
      | transfer => rw [r.step, e]; simp [advance, zero]
      | receipt p =>
        rw [r.step, e]
        simp only [advance]
        split <;> exact ⟨off, seed⟩
      | _ => rw [r.step, e]; simp [advance, off, seed]
    · exact Or.inl ⟨t, a, by omega, h⟩

theorem last_bounded (r : Run) (t : Nat) :
    (r.cell t).latest.order ≤ r.reservations.high t := by
  rcases latest_origin r t with ⟨i, a, hi, h⟩ | ⟨zero, _⟩
  · exact reserved_before (r.record i a _ h).1 hi
  · omega

theorem latest_monotone (r : Run) {i j : Nat} (h : i ≤ j) :
    (r.cell i).latest.order ≤ (r.cell j).latest.order := by
  induction h with
  | refl => exact Nat.le_refl _
  | @step j _ ih =>
    rcases latest_step r j with same | ⟨a, e⟩
    · rw [same]
      exact ih
    · have new := reserved_above (r.record j a _ e).1
      have old := last_bounded r j
      exact Nat.le_trans ih (Nat.le_of_lt (Nat.lt_of_le_of_lt old new))

theorem same_order_same_packet (r : Run) {i j : Nat} {p q : Packet}
    (a : Witnessed r i p) (b : Witnessed r j q) (eq : p.order = q.order) : p = q := by
  obtain ⟨u, x, _, hx⟩ := a
  obtain ⟨v, y, _, hy⟩ := b
  exact (reservation_unique (r.record u x p hx).1 (r.record v y q hy).1 eq).2

theorem attempt_read (r : Run) {i : Nat} (send : r.op i = .dispatch) :
    Witnessed r i (r.cell i).latest := by
  rcases latest_origin r i with h | h
  · exact h
  · have ready := (r.ready i send).1
    simp [h.2.1] at ready

theorem effect_origin (r : Run) {t : Nat} {p : Packet}
    (h : r.delivery.event t = .apply p) :
    ∃ i u a, a.opened < u ∧ u < i ∧ i < t ∧ r.op a.opened = .beginRead a.kind ∧
      r.op u = .record a p ∧ Reserved r.reservations u p ∧ p.value = r.source a.opened ∧
      r.op i = .dispatch ∧ Authorized r.grants r.mirror i (r.op i) p := by
  obtain ⟨i, it, sent, eq⟩ := r.original t p h
  obtain ⟨u, a, ui, rec⟩ := attempt_read r sent
  rw [eq] at rec
  have read := r.read u a (Or.inl ⟨_, rec⟩)
  have data := r.record u a p rec
  exact ⟨i, u, a, read.1, ui, it, read.2.1, rec, data.1, data.2.trans read.2.2.1,
    sent, r.authorized i p (Or.inl ⟨sent, eq.symm⟩)⟩

/-- When a new run imports a certified upper bound, every effective
reservation exceeds both the installed floor and every covered old threat.
The operator still has to justify exclusivity and the threat census. -/
theorem reentry_effect_bound (r : Run) (c : Reentry)
    (certificate : CanReenter c) (imported : c.upper ≤ r.reservations.high 0)
    {t : Nat} {p : Packet} (effect : r.delivery.event t = .apply p) :
    (r.delivery.state 0).winner.order < p.order ∧
    ∀ k v, c.threat k v → c.covered k ∧ v < p.order := by
  obtain ⟨_, u, _, _, _, _, _, _, saved, _⟩ := effect_origin r effect
  have higher := Nat.lt_of_le_of_lt (high_mono r.reservations (Nat.zero_le u))
    (reserved_above saved)
  refine ⟨Nat.lt_of_le_of_lt r.floor higher, ?_⟩
  intro k v threat
  obtain ⟨covered, bounded⟩ := certificate.2.2 k v threat
  exact ⟨covered, Nat.lt_of_le_of_lt (Nat.le_trans bounded imported) higher⟩

theorem forced_read_after_acceptance (r : Run) {t j : Nat} {a : Sample}
    (h : ReadAt (r.op t) a) (target : a.kind = .forced j) : j < a.opened ∧ a.opened < t := by
  have e := r.read t a h
  have f := e.2.2.2.1
  simp [Timely, target] at f
  exact ⟨f, e.1⟩

theorem comparison_supported (r : Run) (t : Nat)
    (h : (r.cell t).revisit = false) :
    (r.cell t).base = some (r.cell t).latest.value := by
  induction t with
  | zero =>
    obtain ⟨_, eq⟩ := r.initial
    simp [eq, enroll] at h
  | succ t ih =>
    rw [r.step] at h ⊢
    cases e : r.op t with
    | record a p =>
      cases k : a.kind <;> simp [e, advance, install, k] at h ⊢ <;> exact h.2
    | receipt p =>
      rw [e] at h
      simp only [advance] at h ⊢
      split at h <;> split <;> first | exact ih h | contradiction
    | _ => simp [e, advance] at h ⊢ <;> exact ih h

/-- A generation remains accounted for by pending work (including coarse
coverage), its single frozen attempt or a matching successful effect. -/
theorem current_covered (r : Run) (t : Nat)
    (pos : 0 < (r.cell t).latest.order)
    (act : actionable r.mirror (r.cell t).latest.value = true) :
    (r.cell t).pending = true ∨ (r.cell t).flight = some (r.cell t).latest ∨
      Applied r t (r.cell t).latest := by
  induction t with
  | zero =>
    obtain ⟨_, eq⟩ := r.initial
    simp [eq, enroll] at pos
  | succ t ih =>
    rw [r.step] at pos act ⊢
    cases e : r.op t with
    | record a p =>
      rw [e] at act
      exact Or.inl act
    | dispatch => exact Or.inr (Or.inl rfl)
    | transfer =>
      rw [e] at pos act
      simp only [advance] at pos act
      exact Or.inl (by simp [advance, Nat.ne_of_gt pos, act])
    | receipt p =>
      rw [e] at pos act
      simp only [advance] at pos act ⊢
      split
      · rename_i matchFlight
        simp only [matchFlight, ↓reduceIte] at pos act
        rcases ih pos act with pending | flying | ⟨u, ut, hu⟩
        · exact Or.inl pending
        · have eq := Option.some.inj (matchFlight.symm.trans flying)
          obtain ⟨u, ut, hu⟩ := r.evidence t p e matchFlight
          exact Or.inr (Or.inr ⟨u, by omega, eq ▸ hu⟩)
        · exact Or.inr (Or.inr ⟨u, by omega, hu⟩)
      · rename_i stale
        simp only [stale, ↓reduceIte] at pos act
        rcases ih pos act with pending | flying | ⟨u, ut, hu⟩
        · exact Or.inl pending
        · exact Or.inr (Or.inl flying)
        · exact Or.inr (Or.inr ⟨u, by omega, hu⟩)
    | _ =>
      rw [e] at pos act
      rcases ih pos act with pending | flying | ⟨u, ut, hu⟩
      · exact Or.inl pending
      · exact Or.inr (Or.inl flying)
      · exact Or.inr (Or.inr ⟨u, by omega, hu⟩)

/-- Accounting for a suppressed observation on one route. Pending work
includes a required reread after eviction. A successful effect establishes
history, not the current contents of a shared sink. -/
theorem skip_covered (r : Run) {t : Nat} {a : Sample}
    (skip : r.op t = .suppress a) (sound : SoundComparisons r) :
    Witnessed r t (r.cell t).latest ∧ (r.cell t).base = some a.value ∧
    (r.cell t).latest.value = a.value ∧
    (actionable r.mirror a.value = true →
      (r.cell t).pending = true ∨ (r.cell t).flight = some (r.cell t).latest ∨
      Applied r t (r.cell t).latest) := by
  obtain ⟨_, clean, old, eq, matched⟩ := r.skipped t a skip
  have base := eq.trans (congrArg some (sound t a old skip eq matched))
  have same := Option.some.inj ((comparison_supported r t clean).symm.trans base)
  have origin := (latest_origin r t).resolve_right (by simp [clean])
  refine ⟨origin, base, same, fun act => current_covered r t ?_ (same.symm ▸ act)⟩
  obtain ⟨i, b, _, h⟩ := origin
  have := reserved_above (r.record i b _ h).1
  omega

theorem obligation_preserved (r : Run) {i t : Nat} {a : Sample} {p : Packet}
    (rec : r.op i = .record a p) (later : i < t) :
    p.order ≤ (r.cell t).latest.order ∧
    (actionable r.mirror (r.cell t).latest.value = false ∨
      (r.cell t).pending = true ∨ (r.cell t).flight = some (r.cell t).latest ∨
      Applied r t (r.cell t).latest) := by
  have bound := latest_monotone r later
  rw [r.step i, rec] at bound
  change p.order ≤ _ at bound
  refine ⟨bound, ?_⟩
  cases e : actionable r.mirror (r.cell t).latest.value with
  | false => exact Or.inl rfl
  | true =>
    have hp := reserved_above (r.record i a p rec).1
    exact Or.inr (current_covered r t (by omega) e)


/-! ## Service of pending work

The route's scheduler sweeps the ranks of its frozen page slots independently
of the source walk. A crossing selects pending work. Selecting an armed slot
again is harmless. Service of a continuously enabled class only promises one
step of that class. In particular a receipt cannot itself change the reader.
-/

structure Service (r : Run) where
  slots : Sweep
  rank : Nat
  cut : Nat
  range : ∀ t, cut ≤ t → Wrap (slots.cur t) (slots.cur (t+1)) →
    (r.cell t).pending = true → rank < (slots.cur (t+1)).top
  select : ∀ t, Cross slots rank t → (r.cell t).pending = true → r.op t = .protect
  lineage : ∀ t, cut ≤ t → r.op t ≠ .invalidate
  process : ∀ n p, (∀ t, n ≤ t → (r.cell t).flight = some p) →
    ∃ t, n ≤ t ∧ (r.op t = .receipt p ∨ r.op t = .transfer)
  /-- Under infinitely many original dispatches the adapter cannot abandon
  every one to uncertainty. No condition on the contents of a receipt appears. -/
  progress : ∀ n, (∀ i, n ≤ i → ∃ t, i ≤ t ∧ r.op t = .dispatch) →
    ∃ t, n ≤ t ∧ r.op t = .dispatch ∧
      ∀ u, t < u → (r.cell u).flight = some (r.cell t).latest → r.op u ≠ .transfer
  recover : ∀ n, (∀ t, n ≤ t → (r.cell t).pending = true ∧ (r.cell t).armed = true ∧
    (r.cell t).reread = true) → ∃ t a p, n ≤ t ∧ r.op t = .record a p
  issue : ∀ n, (∀ t, n ≤ t → Ready (r.cell t)) → ∃ t, n ≤ t ∧ r.op t = .dispatch
  publish : PublicationService r.delivery

theorem flight_released {r : Run} (service : Service r) {n : Nat} {p : Packet}
    (h : (r.cell n).flight = some p) :
    ∃ t, n ≤ t ∧ (r.cell t).flight = some p ∧ (r.op t = .receipt p ∨ r.op t = .transfer) := by
  apply Classical.byContradiction
  intro no
  have stuck : ∀ t, n ≤ t → (r.cell t).flight = some p := by
    intro t nt
    induction nt with
    | refl => exact h
    | @step t nt ih =>
      rw [r.step]
      cases e : r.op t with
      | dispatch =>
        have clear := (r.ready t e).2.2.2
        simp [ih] at clear
      | transfer => exact False.elim (no ⟨t, nt, ih, Or.inr e⟩)
      | receipt q =>
        simp only [advance]
        split
        · rename_i matchFlight
          have eq := Option.some.inj (matchFlight.symm.trans ih)
          subst q
          exact False.elim (no ⟨t, nt, ih, Or.inl e⟩)
        · exact ih
      | _ => exact ih
  obtain ⟨t, nt, ack⟩ := service.process n p stuck
  exact no ⟨t, nt, stuck t nt, ack⟩

theorem flight_completes {r : Run} (service : Service r) {n : Nat} {p : Packet}
    (h : (r.cell n).flight = some p)
    (held : ∀ t, n ≤ t → (r.cell t).flight = some p → r.op t ≠ .transfer) :
    ∃ t, n ≤ t ∧ (r.cell t).flight = some p ∧ r.op t = .receipt p ∧ Applied r t p := by
  obtain ⟨t, nt, live, ack | abandoned⟩ := flight_released service h
  · exact ⟨t, nt, live, ack, r.evidence t p ack live⟩
  · exact False.elim (held t nt live abandoned)

theorem flight_clears {r : Run} (service : Service r) (n : Nat) :
    ∃ t, n ≤ t ∧ (r.cell t).flight = none := by
  cases e : (r.cell n).flight with
  | none => exact ⟨n, Nat.le_refl _, e⟩
  | some p =>
    obtain ⟨t, nt, h, ack | transfer⟩ := flight_released service e
    · exact ⟨t+1, by omega, by rw [r.step, ack]; simp [advance, h]⟩
    · exact ⟨t+1, by omega, by rw [r.step, transfer]; rfl⟩

theorem no_send_keeps_free (r : Run) {n : Nat}
    (h : (r.cell n).flight = none) (quiet : ∀ i, n ≤ i → r.op i ≠ .dispatch)
    (t : Nat) (nt : n ≤ t) : (r.cell t).flight = none := by
  induction nt with
  | refl => exact h
  | @step t nt ih =>
    rw [r.step]
    cases e : r.op t with
    | dispatch => exact False.elim (quiet t nt e)
    | receipt p => simp [advance, ih]
    | transfer => rfl
    | _ => exact ih

theorem pending_survives (r : Run) {t : Nat}
    (pending : (r.cell t).pending = true) (quiet : r.op t ≠ .dispatch)
    (act : actionable r.mirror (r.cell (t+1)).latest.value = true) :
    (r.cell (t+1)).pending = true ∧
    ((r.cell t).armed = true → (r.cell (t+1)).armed = true) := by
  rw [r.step] at act ⊢
  cases e : r.op t with
  | record a p =>
    rw [e] at act
    change actionable _ p.value = true at act
    simp [advance, install, act]
  | transfer =>
    rw [e] at act
    have order : (r.cell t).latest.order ≠ 0 := by
      rcases latest_origin r t with ⟨i, a, _, h⟩ | h
      · have := reserved_above (r.record i a _ h).1
        omega
      · simp [pending] at h
    simp only [advance] at act
    simp [advance, order, act]
  | dispatch => exact False.elim (quiet e)
  | receipt p => simp only [advance]; split <;> exact ⟨pending, id⟩
  | protect => simp [advance, pending]
  | _ => exact ⟨pending, id⟩

theorem protected_payload_available {r : Run} (svc : Service r) {n : Nat}
    (cut : svc.cut ≤ n)
    (armed : ∀ t, n ≤ t → (r.cell t).pending = true ∧ (r.cell t).armed = true) :
    ∃ i, n ≤ i ∧ ∀ t, i ≤ t → (r.cell t).reread = false := by
  have first : ∃ i, n ≤ i ∧ (r.cell i).reread = false := by
    apply Classical.byContradiction
    intro no
    obtain ⟨i, a, p, ni, e⟩ := svc.recover n (by
      intro t nt
      refine ⟨(armed t nt).1, (armed t nt).2, ?_⟩
      cases h : (r.cell t).reread
      · exact False.elim (no ⟨t, nt, h⟩)
      · rfl)
    exact no ⟨i+1, by omega, by rw [r.step, e]; rfl⟩
  obtain ⟨i, ni, hi⟩ := first
  refine ⟨i, ni, ?_⟩
  intro t it
  induction it with
  | refl => exact hi
  | @step t it ih =>
    have bound : i ≤ t := it
    rw [r.step]
    cases e : r.op t with
    | invalidate => exact False.elim (svc.lineage t (by omega) e)
    | record a p => rfl
    | transfer => simp [advance, ih, (armed t (by omega)).1]
    | overflow => simp [advance, ih, (armed t (by omega)).2]
    | receipt p => simp only [advance]; split <;> exact ih
    | _ => exact ih

/-- Endless arrival, coarsening, equality, lost responses and work elsewhere
cannot evict the protected slot. Its older flight may finish independently. -/
theorem protected_dispatch {r : Run} (svc : Service r) {n : Nat}
    (due : (r.cell n).pending = true)
    (act : ∀ t, n ≤ t → actionable r.mirror (r.cell t).latest.value = true) :
    ∃ t, n ≤ t ∧ r.op t = .dispatch := by
  apply Classical.byContradiction
  intro no
  have quiet : ∀ i, n ≤ i → r.op i ≠ .dispatch := fun i hi e => no ⟨i, hi, e⟩
  have pending : ∀ t, n ≤ t → (r.cell t).pending = true := by
    intro t nt
    induction nt with
    | refl => exact due
    | @step t nt ih => exact (pending_survives r ih (quiet t nt) (act _ (Nat.le.step nt))).1
  have scope : InScope svc.slots svc.rank (max n svc.cut) :=
    fun t ht wrap => svc.range t (by omega) wrap (pending t (by omega))
  obtain ⟨i, hi, crossing⟩ := recurring_crossing scope (max n svc.cut)
  have chosen := svc.select i crossing (pending i (by omega))
  have armed : ∀ t, i+1 ≤ t → (r.cell t).pending = true ∧ (r.cell t).armed = true := by
    intro t it
    refine ⟨pending t (by omega), ?_⟩
    induction it with
    | refl => rw [r.step, chosen]; exact pending i (by omega)
    | @step t it ih =>
      have bound : i+1 ≤ t := it
      exact (pending_survives r (pending t (by omega)) (quiet t (by omega))
        (act _ (by omega))).2 ih
  obtain ⟨u, iu, payload⟩ := protected_payload_available svc (by omega) armed
  obtain ⟨j, uj, free⟩ := flight_clears svc u
  obtain ⟨t, jt, send⟩ := svc.issue j (by
    intro t jt
    have a := armed t (by omega)
    exact ⟨a.1, a.2, payload t (by omega),
      no_send_keeps_free r free (fun v jv => quiet v (by omega)) t jt⟩)
  exact no ⟨t, by omega, send⟩

theorem dispatch_processed {r : Run} (svc : Service r) {t : Nat}
    (send : r.op t = .dispatch)
    (held : ∀ u, t < u → (r.cell u).flight = some (r.cell t).latest → r.op u ≠ .transfer) :
    ∃ i, r.delivery.event i = .apply (r.cell t).latest := by
  have flight : (r.cell (t+1)).flight = some (r.cell t).latest := by
    rw [r.step, send]
    rfl
  obtain ⟨_, _, _, _, i, _, h⟩ := flight_completes svc flight held
  exact ⟨i, h⟩

/-- A matching effect may already precede the observation that was suppressed.
A forced observation reserves a new order and excludes that alternative. -/
theorem applicable_effect {r : Run} (svc : Service r) {n : Nat}
    (pos : 0 < (r.cell n).latest.order)
    (act : ∀ t, n ≤ t → actionable r.mirror (r.cell t).latest.value = true) :
    ∃ i p, r.delivery.event i = .apply p ∧ (r.cell n).latest.order ≤ p.order := by
  apply Classical.byContradiction
  intro no
  have recurring : ∀ k, n ≤ k → ∃ t, k ≤ t ∧ r.op t = .dispatch := by
    intro k nk
    have le := latest_monotone r nk
    rcases current_covered r k (Nat.lt_of_lt_of_le pos le) (act k nk) with
      due | flight | ⟨i, _, he⟩
    · exact protected_dispatch svc due (fun t kt => act t (Nat.le_trans nk kt))
    · obtain ⟨u, ku, live, ack | transfer⟩ := flight_released svc flight
      · obtain ⟨i, _, he⟩ := r.evidence u _ ack live
        exact False.elim (no ⟨i, _, he, le⟩)
      · have lu := latest_monotone r (Nat.le_trans nk ku)
        have positive : (r.cell u).latest.order ≠ 0 := by omega
        have due : (r.cell (u+1)).pending = true := by
          rw [r.step, transfer]
          simp [advance, positive, act u (by omega)]
        obtain ⟨t, ut, send⟩ := protected_dispatch svc due (fun t ut => act t (by omega))
        exact ⟨t, by omega, send⟩
    · exact False.elim (no ⟨i, _, he, le⟩)
  have success : ∃ t, n ≤ t ∧ r.op t = .dispatch ∧
      ∀ u, t < u → (r.cell u).flight = some (r.cell t).latest → r.op u ≠ .transfer :=
    svc.progress n recurring
  obtain ⟨t, nt, send, held⟩ := success
  obtain ⟨i, e⟩ := dispatch_processed svc send held
  exact no ⟨i, _, e, latest_monotone r nt⟩


/-! ## From page commits to a settled observation -/

/-- A successful durable page covers each rank it crosses. For a mirror this
can require a separate sink enumeration and an authoritative source
recheck. The theorem uses no service from a different route. -/
structure Walk (r : Run) where
  sweep : Sweep
  rank : Nat
  cut : Nat
  range : InScope sweep rank cut
  page : ∀ t, Cross sweep rank t → ∃ a, ReadAt (r.op t) a

def ForcedWalk {r : Run} (w : Walk r) : Prop :=
  ∀ t a, Cross w.sweep w.rank t → ReadAt (r.op t) a → a.kind ≠ .follow

/-- A persistent live input justifies recurring coverage. For a mirror, this
includes a live winning row even if its publication is initially hidden.
Enumerating that row requires a visibility boundary or retained identity. -/
def PersistentMember (r : Run) : Prop :=
  FG (fun t => r.source t ≠ none) ∨
    (r.mirror = true ∧ FG (fun t => (r.delivery.state t).winner.value ≠ none))

/-- Coverage of a persistent member can start after both enrollment and
publication. A gap between returned ranks alone imposes no read obligation. -/
def Membership (s : Sweep) (k : Nat) (r : Run) (accept : Kind → Prop) : Prop :=
  PersistentMember r → ∃ cut, InScope s k cut ∧
    ∀ t, cut ≤ t → Cross s k t → ∃ a, ReadAt (r.op t) a ∧ accept a.kind

theorem fresh_crossing {r : Run} {s : Sweep} {k cut : Nat} {accept : Kind → Prop}
    (scope : InScope s k cut)
    (page : ∀ t, cut ≤ t → Cross s k t → ∃ a, ReadAt (r.op t) a ∧ accept a.kind)
    (n : Nat) :
    ∃ t a, Cross s k t ∧ ReadAt (r.op t) a ∧ n ≤ a.opened ∧ accept a.kind := by
  obtain ⟨u, nu, first⟩ := recurring_crossing scope (max n cut)
  obtain ⟨b, prior, _⟩ := page u (by omega) first
  obtain ⟨t, ut, cross⟩ := recurring_crossing scope (u+1)
  obtain ⟨a, read, kind⟩ := page t (by omega) cross
  have fresh := (r.read t a read).2.2.2.2.1 u b ut prior
  exact ⟨t, a, cross, read, by omega, kind⟩

theorem fresh_visit {r : Run} (w : Walk r) (n : Nat) :
    ∃ t a, Cross w.sweep w.rank t ∧ ReadAt (r.op t) a ∧ n ≤ a.opened := by
  obtain ⟨t, a, cross, read, fresh, _⟩ := fresh_crossing (r := r) (accept := fun _ => True)
    w.range (fun u _ h => by
      obtain ⟨b, hb⟩ := w.page u h
      exact ⟨b, hb, trivial⟩) n
  exact ⟨t, a, cross, read, fresh⟩

structure Chosen (r : Run) (n : Nat) (x : Value) : Prop where
  known : Witnessed r n (r.cell n).latest
  stays : ∀ t, n ≤ t → (r.cell t).latest.value = x

theorem settled_choice (r : Run) {n i : Nat} {a : Sample} {x : Value}
    (stable : ∀ j, n ≤ j → r.source j = x)
    (read : ReadAt (r.op i) a) (fresh : n ≤ a.opened)
    (sound : r.op i = .suppress a → SoundComparisons r) : Chosen r (i+1) x := by
  have observation := r.read i a read
  have value := observation.2.2.1.trans (stable _ fresh)
  have first : Witnessed r (i+1) (r.cell (i+1)).latest ∧ (r.cell (i+1)).latest.value = x := by
    rw [r.step]
    rcases read with ⟨p, written⟩ | suppressed
    · rw [written]
      exact ⟨⟨i, a, by omega, written⟩, (r.record i a p written).2.trans value⟩
    · rw [suppressed]
      obtain ⟨⟨j, b, ji, e⟩, _, same, _⟩ := skip_covered r suppressed (sound suppressed)
      exact ⟨⟨j, b, by omega, e⟩, same.trans value⟩
  refine ⟨first.1, ?_⟩
  intro t it
  induction it with
  | refl => exact first.2
  | @step t it ih =>
    rcases latest_step r t with same | ⟨b, newer⟩
    · rw [same]
      exact ih
    · have observed := r.read t b (Or.inl ⟨_, newer⟩)
      have after := observed.2.2.2.2.1 i a it read
      have before := observation.1
      exact (r.record t b _ newer).2.trans (observed.2.2.1.trans (stable _ (by omega)))

theorem chosen_positive {r : Run} {n : Nat} {x : Value} (choice : Chosen r n x) :
    0 < (r.cell n).latest.order := by
  obtain ⟨i, a, _, h⟩ := choice.known
  have := reserved_above (r.record i a _ h).1
  omega

theorem chosen_effect {r : Run} {n : Nat} {x : Value} (choice : Chosen r n x)
    (svc : Service r) (allowed : actionable r.mirror x = true) :
    ∃ i p, r.delivery.event i = .apply p ∧ (r.cell n).latest.order ≤ p.order := by
  apply applicable_effect svc (chosen_positive choice)
  intro t nt
  rw [choice.stays t nt]
  exact allowed

/-- An old equal observation may have survived suppression. In that case any
earlier dispatch with sufficiently high order has the identical reservation. -/
theorem chosen_payload {r : Run} {n t : Nat} {x : Value} {p : Packet}
    (choice : Chosen r n x) (effect : r.delivery.event t = .apply p)
    (large : (r.cell n).latest.order ≤ p.order) : p.value = x := by
  obtain ⟨i, _, send, eq⟩ := r.original t p effect
  subst p
  rcases Nat.le_total n i with ni | earlier
  · exact choice.stays i ni
  · have same := same_order_same_packet r (attempt_read r send) choice.known
      (Nat.le_antisymm (latest_monotone r earlier) large)
    rw [same]
    exact choice.stays n (Nat.le_refl _)

/-! ## Reader theorem for the unified delivery contract -/

/-- Any remaining harmful foreign effect, delayed publication or stale Hub
effect moves the interference boundary forward. Correct old packets are
harmless. No foreign writer has to report its last event to the Hub. -/
structure QuietAfter (r : Run) (x : Value) (stable cut : Nat) : Prop where
  external : ∀ t y, cut ≤ t → r.delivery.event t = .interfere y → y = x
  delayed : NoBadPublication r.delivery x cut
  stale : ∀ t i a p, cut ≤ t → r.delivery.event t = .apply p →
    r.op i = .record a p → a.opened < stable → p.value = x

theorem shared_effect_payload {r : Run} {x : Value} {start cut t : Nat}
    (stable : ∀ j, start ≤ j → r.source j = x) (quiet : QuietAfter r x start cut)
    (after : cut ≤ t) {p : Packet} (h : r.delivery.event t = .apply p) : p.value = x := by
  obtain ⟨_, u, a, _, _, _, _, rec, _, source, _⟩ := effect_origin r h
  rcases Nat.lt_or_ge a.opened start with early | settled
  · exact quiet.stale t u a p after h rec early
  · exact source.trans (stable a.opened settled)

/-- After the last threat, a correct winner suffices even if the reader
still lags. No further source observation or attempt is required. -/
theorem quiet_winner_converges {r : Run} (publish : PublicationService r.delivery)
    {x : Value} {start cut n : Nat} (stable : ∀ j, start ≤ j → r.source j = x)
    (quiet : QuietAfter r x start cut) (after : cut ≤ n)
    (correct : (r.delivery.state n).winner.value = x) :
    FG (fun t => (r.delivery.state t).reader.value = x) := by
  apply publication_converges r.delivery publish (n := n)
  · intro u nu
    induction nu with
    | refl => exact correct
    | @step u nu ih =>
      rw [r.delivery.step]
      cases h : r.delivery.event u with
      | apply q => exact shared_effect_payload stable quiet (Nat.le_trans after nu) h
      | interfere y => exact quiet.external u y (Nat.le_trans after nu) h
      | _ => exact ih
  · intro u y nu late
    exact quiet.delayed u y (Nat.le_trans after nu) late

/-- An absent source needs coverage only in the remaining case, where a
live winner persists. A reader showing absence alone cannot close the case. -/
theorem member_or_agreement {r : Run} (publish : PublicationService r.delivery)
    {x : Value} {start cut : Nat} (allowed : actionable r.mirror x = true)
    (stable : ∀ j, start ≤ j → r.source j = x) (quiet : QuietAfter r x start cut) :
    PersistentMember r ∨ FG (fun t => (r.delivery.state t).reader.value = x) := by
  cases x with
  | some y => exact .inl (.inl ⟨start, fun t ht => by simp [stable t ht]⟩)
  | none =>
    by_cases hit : ∃ t, cut ≤ t ∧ (r.delivery.state t).winner.value = none
    · obtain ⟨t, ct, correct⟩ := hit
      exact .inr (quiet_winner_converges publish stable quiet ct correct)
    · exact .inl (.inr ⟨by simpa [actionable] using allowed, cut,
        fun t ct correct => hit ⟨t, ct, correct⟩⟩)

/-- An accepted write alone is insufficient. A fresh reservation forces the
winning effect, or a later superseding effect, to follow its own admission. -/
theorem forced_correction {r : Run} (svc : Service r)
    {x : Value} {start t : Nat} {a : Sample}
    (allowed : actionable r.mirror x = true)
    (stable : ∀ i, start ≤ i → r.source i = x)
    (forced : a.kind ≠ .follow) (read : ReadAt (r.op t) a) (fresh : start ≤ a.opened) :
    ∃ i p, t < i ∧ r.delivery.event i = .apply p ∧ p.value = x := by
  have noSkip : r.op t ≠ .suppress a := by
    intro skip
    have k := (r.skipped t a skip).1
    exact forced k
  have choice := settled_choice r stable read fresh (fun e => False.elim (noSkip e))
  obtain ⟨i, p, h, large⟩ := chosen_effect choice svc allowed
  refine ⟨i, p, ?_, h, chosen_payload choice h large⟩
  obtain ⟨q, written⟩ := read.resolve_right noSkip
  obtain ⟨u, ui, _, hu⟩ := r.original i p h
  have later := reserved_above (r.record t a q written).1
  rw [r.step, written] at large
  change q.order ≤ _ at large
  apply Classical.byContradiction
  intro early
  have bound := Nat.le_trans (last_bounded r u)
    (high_mono r.reservations (show u ≤ t by omega))
  rw [hu] at bound
  omega

/-- A single request needs an actual settled read and timing relative to the
last hostile event. An earlier successful repair need not persist. -/
theorem shared_single_request (r : Run) (svc : Service r)
    {x : Value} {start cut t : Nat} {a : Sample}
    (allowed : actionable r.mirror x = true)
    (stable : ∀ i, start ≤ i → r.source i = x)
    (quiet : QuietAfter r x start cut)
    (forced : a.kind ≠ .follow) (read : ReadAt (r.op t) a)
    (fresh : start ≤ a.opened) (after : cut ≤ t) :
    FG (fun i => (r.delivery.state i).reader.value = x) := by
  obtain ⟨i, p, ti, effect, value⟩ := forced_correction svc allowed stable forced read fresh
  apply quiet_winner_converges svc.publish stable quiet (n := i+1) (by omega)
  rw [r.delivery.step, effect]
  exact value

theorem shared_membership_repair (r : Run)
    (publish : PublicationService r.delivery) (svc : PersistentMember r → Service r)
    {s : Sweep} {k : Nat} (coverage : Membership s k r (fun kind => kind ≠ .follow))
    {x : Value} (allowed : actionable r.mirror x = true)
    (suffix : ∃ start cut, (∀ i, start ≤ i → r.source i = x) ∧ QuietAfter r x start cut) :
    FG (fun t => (r.delivery.state t).reader.value = x) := by
  obtain ⟨start, cut, stable, quiet⟩ := suffix
  rcases member_or_agreement publish allowed stable quiet with member | done
  · obtain ⟨_, scope, page⟩ := coverage member
    obtain ⟨t, a, _, read, fresh, job⟩ :=
      fresh_crossing (r := r) (accept := fun kind => kind ≠ .follow) scope page (max start cut)
    have opened := (r.read t a read).1
    exact shared_single_request r (svc member) allowed stable quiet job read (by omega) (by omega)
  · exact done

theorem shared_recurring_repair (r : Run) (svc : Service r)
    (walk : Walk r) (forced : ForcedWalk walk)
    {x : Value} (allowed : actionable r.mirror x = true)
    (suffix : ∃ start cut, (∀ i, start ≤ i → r.source i = x) ∧ QuietAfter r x start cut) :
    FG (fun i => (r.delivery.state i).reader.value = x) := by
  obtain ⟨start, cut, stable, quiet⟩ := suffix
  obtain ⟨t, a, cross, read, fresh⟩ := fresh_visit walk (max start cut)
  have job := forced t a cross read
  have opened := (r.read t a read).1
  exact shared_single_request r svc allowed stable quiet job read (by omega) (by omega)


/-! ## Transfer uncertainty and automatic resolution on fresh read

A transfer marks the cell uncertain until a fresh read resolves it. There is
no sticky route-wide uncertainty span or separate isolation command. Per-attempt
spend accounting remains in `AttemptLedger` (`outbox.uncertain`).
-/

theorem transfer_preserves_successor (m : Bool) (s : Cell)
    (pos : s.latest.order ≠ 0) (act : actionable m s.latest.value = true) :
    let u := advance m s .transfer
    u.flight = none ∧ u.uncertain = true ∧ u.pending = true ∧ u.latest = s.latest ∧
    u.armed = s.armed ∧ (s.pending = true → u.reread = s.reread) ∧
    (s.pending = false → u.reread = true) := by
  simp [advance, pos, act]
  cases s.pending <;> simp

theorem transfer_requires_authority (r : Run) {t : Nat} (e : r.op t = .transfer) :
    r.grants.recoveryScope t ∧ (r.cell t).flight ≠ none :=
  r.transfer t e

theorem transfer_arms_uncertainty (r : Run) {i : Nat} (h : r.op i = .transfer) :
    (r.cell (i+1)).uncertain = true := by
  rw [r.step, h]
  rfl

theorem uncertainty_clears_on_read (m : Bool) (s : Cell) (a : Sample) (p : Packet) :
    (advance m s (.record a p)).uncertain = false := rfl

theorem invalidate_stops_old_attempt (r : Run) {i u t : Nat} {p : Packet} {a : Sample}
    (e : r.op i = .record a p) (reset : r.op u = .invalidate) (iu : i < u) (ut : u < t) :
    ¬ Attempt (r.cell t) (r.op t) p :=
  fun h => r.current t p i u a h e iu ut reset

/-- A full, authorized, independent recovery scheduler. Rank k can be a
sink-only key. The shared sweep here belongs to this one route. -/
structure RecoveryRounds (route : Nat → Run) (owned : Nat → Prop) where
  sweep : Sweep
  members : ∀ k, owned k → Membership sweep k (route k) (fun kind => kind = .recover)

def RecurringRecovery (route : Nat → Run) (owned : Nat → Prop) : Prop :=
  ∀ i n, owned i → ((route i).cell n).uncertain = true →
    Nonempty (RecoveryRounds route owned)

theorem unique_read {a b : Sample} {op : Op} (ha : ReadAt op a) (hb : ReadAt op b) : a = b := by
  rcases ha with ⟨p, rfl⟩ | rfl <;> simp [ReadAt] at hb <;> exact hb

/-- A transfer at one key arms single-shot recovery until a fresh read resolves it,
even at a different key in the same owned scope. No service on siblings is used. -/
theorem shared_uncertainty_repair (route : Nat → Run) (owned : Nat → Prop)
    (schedule : RecurringRecovery route owned) {i k u : Nat} (origin : owned i)
    (transfer : (route i).op u = .transfer) (target : owned k)
    (publish : PublicationService (route k).delivery)
    (svc : PersistentMember (route k) → Service (route k))
    {x : Value} (allowed : actionable (route k).mirror x = true)
    (suffix : ∃ start cut, (∀ t, start ≤ t → (route k).source t = x) ∧
      QuietAfter (route k) x start cut) :
    FG (fun t => ((route k).delivery.state t).reader.value = x) := by
  obtain ⟨rounds⟩ := schedule i (u+1) origin (transfer_arms_uncertainty _ transfer)
  apply shared_membership_repair (route k) publish svc
    (s := rounds.sweep) (k := k) _ allowed suffix
  intro member
  obtain ⟨cut, scope, page⟩ := rounds.members k target member
  refine ⟨cut, scope, ?_⟩
  intro t ct cross
  obtain ⟨a, read, kind⟩ := page t ct cross
  exact ⟨a, read, by rw [kind]; decide⟩

/-! ## Three-state attempts, disputes and sub-pass Follow -/

inductive TriedState where
  | unsent
  | inFlight
  | ambiguous
  deriving DecidableEq

/-- Deletion cost derived strictly from packet contents: absent values (removals)
always cost `1`, live replacements cost `0`. Caller-supplied costs are forbidden. -/
def packetCost (p : Packet) : Nat := if p.value = none then 1 else 0

/-- `charged` records committed-to-wire removal spend plus an active `inFlight`
tentative reservation. `packet` and `cost` pin the active or ambiguous attempt
so retries cannot substitute a different packet or cost. Removal cost is derived
strictly from `packetCost p`. `BeforeEffect` releases `tentative` only from
`inFlight`, and retries of `ambiguous` never double-charge `charged`. -/
structure AttemptLedger where
  tried : TriedState
  packet : Option Packet
  cost : Nat
  tentative : Nat
  charged : Nat
  limit : Nat
  uncertain : Bool
  deriving DecidableEq

def dispatchAttempt (p : Packet) (l : AttemptLedger) : Option AttemptLedger :=
  let cost := packetCost p
  match l.tried with
  | .unsent =>
    if l.charged + cost ≤ l.limit then
      some {l with
        tried := .inFlight
        packet := some p
        cost := cost
        tentative := cost
        charged := l.charged + cost}
    else none
  | .inFlight => none
  | .ambiguous =>
    if l.packet = some p ∧ l.cost = cost then some l else none

def failBeforeEffect (l : AttemptLedger) : AttemptLedger :=
  match l.tried with
  | .inFlight =>
    {l with
      tried := .unsent
      packet := none
      cost := 0
      tentative := 0
      charged := l.charged - l.tentative}
  | other => {l with tried := other}

def failMaybeApplied (l : AttemptLedger) : AttemptLedger :=
  match l.tried with
  | .inFlight => {l with tried := .ambiguous, tentative := 0, uncertain := true}
  | .ambiguous => {l with uncertain := true}
  | .unsent => l

theorem dispatch_absent_always_charges_one {p : Packet} {l l' : AttemptLedger}
    (idle : l.tried = .unsent) (absent : p.value = none)
    (h : dispatchAttempt p l = some l') :
    l'.cost = 1 ∧ l'.tentative = 1 ∧ l'.charged = l.charged + 1 ∧
    l'.charged ≤ l.limit ∧ l'.packet = some p ∧ l'.tried = .inFlight := by
  have hc : packetCost p = 1 := by simp [packetCost, absent]
  simp only [dispatchAttempt, idle, hc] at h
  split at h
  · rename_i hlim
    cases h
    exact ⟨rfl, rfl, rfl, hlim, rfl, rfl⟩
  · contradiction

theorem before_effect_no_uncertain {l : AttemptLedger}
    (flight : l.tried = .inFlight) (clean : l.uncertain = false) :
    (failBeforeEffect l).uncertain = false ∧ (failBeforeEffect l).tried = .unsent := by
  simp [failBeforeEffect, flight, clean]

theorem before_effect_releases_tentative {p : Packet} {l l' : AttemptLedger}
    (idle : l.tried = .unsent) (dispatched : dispatchAttempt p l = some l') :
    (failBeforeEffect l').charged = l.charged ∧ (failBeforeEffect l').tried = .unsent := by
  simp only [dispatchAttempt, idle] at dispatched
  split at dispatched
  · cases dispatched
    simp [failBeforeEffect]
  · contradiction

theorem retry_no_double_charge {p : Packet} {l : AttemptLedger}
    (ambig : l.tried = .ambiguous) (pinned : l.packet = some p)
    (sameCost : l.cost = packetCost p) :
    dispatchAttempt p l = some l := by
  simp [dispatchAttempt, ambig, pinned, sameCost]

theorem retry_rejects_mismatched_packet {p : Packet} {l : AttemptLedger}
    (ambig : l.tried = .ambiguous) (mismatch : l.packet ≠ some p ∨ l.cost ≠ packetCost p) :
    dispatchAttempt p l = none := by
  simp only [dispatchAttempt, ambig]
  split
  · rename_i h
    exact False.elim (mismatch.elim (fun np => np h.1) (fun nc => nc h.2))
  · rfl

theorem ambiguous_keeps_charge {l : AttemptLedger} (ambig : l.tried = .ambiguous) :
    (failBeforeEffect l).charged = l.charged ∧ (failBeforeEffect l).tried = .ambiguous := by
  simp [failBeforeEffect, ambig]

theorem run_retry_matches_ledger (r : Run) {i : Nat} {p : Packet}
    {l : AttemptLedger} (retry : r.op i = .retry p) (absent : p.value = none)
    (ambig : l.tried = .ambiguous) (pinned : l.packet = some p)
    (sameCost : l.cost = packetCost p) :
    r.grants.spent i = r.grants.spent (i+1) ∧
    dispatchAttempt p l = some l ∧
    (failBeforeEffect l).charged = l.charged := by
  have h := retry_removal_no_double_charge r retry absent
  exact ⟨h.2.2.1, retry_no_double_charge ambig pinned sameCost, (ambiguous_keeps_charge ambig).1⟩

theorem maybe_applied_commits_charge {l : AttemptLedger} (flight : l.tried = .inFlight) :
    (failMaybeApplied l).charged = l.charged ∧ (failMaybeApplied l).uncertain = true ∧
    (failMaybeApplied l).tried = .ambiguous := by
  simp [failMaybeApplied, flight]

def confirmAttempt (l : AttemptLedger) : AttemptLedger :=
  match l.tried with
  | .inFlight => {l with tried := .unsent, packet := none, cost := 0, tentative := 0}
  | .ambiguous => {l with tried := .unsent, packet := none, cost := 0, tentative := 0}
  | .unsent => l

def committedSpend (l : AttemptLedger) : Nat := l.charged - l.tentative

def LedgerWellFormed (l : AttemptLedger) : Prop :=
  l.tentative ≤ l.charged ∧ l.charged ≤ l.limit ∧
  (l.tried ≠ .inFlight → l.tentative = 0) ∧
  (l.tried = .unsent → l.packet = none ∧ l.cost = 0) ∧
  (l.tried ≠ .unsent →
    ∃ p, l.packet = some p ∧ l.cost = packetCost p ∧ l.cost ≤ l.charged)

theorem dispatch_preserves_ledger {p : Packet} {l l' : AttemptLedger}
    (wf : LedgerWellFormed l) (h : dispatchAttempt p l = some l') :
    LedgerWellFormed l' ∧ committedSpend l ≤ committedSpend l' := by
  rcases wf with ⟨ht, hl, hnt, hidle, hact⟩
  cases htried : l.tried <;> simp [dispatchAttempt, htried] at h
  · rcases h with ⟨hlim, rfl⟩
    have hz : l.tentative = 0 := hnt (by simp [htried])
    simp only [LedgerWellFormed, committedSpend, hz]
    exact ⟨⟨Nat.le_add_left _ _, hlim, by simp, by simp,
      by intro _; exact ⟨p, rfl, rfl, Nat.le_add_left _ _⟩⟩, by omega⟩
  · rcases h with ⟨_, _, rfl⟩
    exact ⟨⟨ht, hl, hnt, hidle, hact⟩, Nat.le_refl _⟩

theorem before_effect_preserves_ledger {l : AttemptLedger} (wf : LedgerWellFormed l) :
    LedgerWellFormed (failBeforeEffect l) ∧
    committedSpend l = committedSpend (failBeforeEffect l) := by
  rcases wf with ⟨ht, hl, hnt, hidle, hact⟩
  cases htried : l.tried <;> simp [failBeforeEffect, htried, LedgerWellFormed, committedSpend]
  · exact ⟨ht, hl, hnt (by simp [htried]), hidle (by simp [htried])⟩
  · omega
  · exact ⟨ht, hl, hnt (by simp [htried]), hact (by simp [htried])⟩

theorem maybe_applied_preserves_ledger {l : AttemptLedger} (wf : LedgerWellFormed l) :
    LedgerWellFormed (failMaybeApplied l) ∧
    committedSpend l ≤ committedSpend (failMaybeApplied l) := by
  rcases wf with ⟨ht, hl, hnt, hidle, hact⟩
  cases htried : l.tried <;> simp [failMaybeApplied, htried, LedgerWellFormed, committedSpend]
  · exact ⟨ht, hl, hnt (by simp [htried]), hidle (by simp [htried])⟩
  · exact ⟨hl, hact (by simp [htried])⟩
  · exact ⟨ht, hl, hnt (by simp [htried]), hact (by simp [htried])⟩

theorem confirm_preserves_ledger {l : AttemptLedger} (wf : LedgerWellFormed l) :
    LedgerWellFormed (confirmAttempt l) ∧
    committedSpend l ≤ committedSpend (confirmAttempt l) := by
  rcases wf with ⟨ht, hl, hnt, hidle, hact⟩
  cases htried : l.tried <;> simp [confirmAttempt, htried, LedgerWellFormed, committedSpend]
  · exact ⟨ht, hl, hnt (by simp [htried]), hidle (by simp [htried])⟩
  · exact hl
  · exact hl

structure DisputeRecord where
  disputed : Nat
  streak : Nat
  revisit : Bool
  held : Bool
  deriving DecidableEq

/-- Records a disputed batch carrying `n` disputed items. `streak` increments
by one batch (matching Rust's `readback_streak`) and holds when `cap ≤ streak`. -/
def recordDisputeBatch (r : DisputeRecord) (n : Nat) (holdAfter : Option Nat) : DisputeRecord :=
  let nextStreak := r.streak + 1
  let stop := match holdAfter with | some cap => decide (cap ≤ nextStreak) | none => false
  {disputed := r.disputed + n, streak := nextStreak, revisit := true, held := r.held || stop}

/-- Records a confirmed clean batch, resetting `streak` to zero while keeping
cumulative `disputed` item history and any existing `held` latch. -/
def recordCleanBatch (r : DisputeRecord) : DisputeRecord :=
  {r with streak := 0}

def certifiesCoverage (r : DisputeRecord) (scopeAll notSeed : Bool) : Bool :=
  scopeAll && notSeed && decide (r.disputed = 0)

theorem dispute_suppresses_coverage (r : DisputeRecord) (n : Nat) (holdAfter : Option Nat)
    (scopeAll notSeed : Bool) (pos : 0 < n) :
    certifiesCoverage (recordDisputeBatch r n holdAfter) scopeAll notSeed = false := by
  unfold certifiesCoverage recordDisputeBatch
  have hn : n ≠ 0 := by omega
  simp [hn]

theorem dispute_arms_revisit (r : DisputeRecord) (n : Nat) (holdAfter : Option Nat) :
    (recordDisputeBatch r n holdAfter).revisit = true := rfl

theorem dispute_keeps_running_without_cap (r : DisputeRecord) (n : Nat) (openRoute : r.held = false) :
    (recordDisputeBatch r n none).held = false := by
  simp [recordDisputeBatch, openRoute]

theorem dispute_batch_streak_not_item_count (r : DisputeRecord) (n cap : Nat)
    (openRoute : r.held = false) (below : r.streak + 1 < cap) :
    (recordDisputeBatch r n (some cap)).held = false ∧
    (recordDisputeBatch r n (some cap)).streak = r.streak + 1 := by
  have hnc : ¬ cap ≤ r.streak + 1 := by omega
  simp [recordDisputeBatch, openRoute, hnc]

theorem dispute_streak_holds_at_cap (r : DisputeRecord) (n cap : Nat)
    (reached : cap ≤ r.streak + 1) :
    (recordDisputeBatch r n (some cap)).held = true := by
  simp [recordDisputeBatch, reached]

theorem clean_batch_resets_streak (r : DisputeRecord) :
    (recordCleanBatch r).streak = 0 ∧
    (recordCleanBatch r).disputed = r.disputed ∧
    (recordCleanBatch r).held = r.held :=
  ⟨rfl, rfl, rfl⟩

/-! ## Compare-before-write Refresh, per-pass delete caps and two-pass absence -/

/-- Compare-before-write Refresh step: skips enqueueing when the live consumer
reader already matches `obs`, no waiting or in-flight row exists, uncertainty is
clear, and the key is not quarantined. Marks `revisit := true` whenever `obs`
differs from `base` so Follow cannot suppress a subsequent reversion. -/
def cbwRefresh (s : Cell) (actualSink obs : Value) (quarantined : Bool) : Cell :=
  if actualSink = obs ∧ s.pending = false ∧ s.flight = none ∧
     s.uncertain = false ∧ quarantined = false then
    if s.base = some obs then s
    else {s with revisit := true}
  else
    install s true (.forced 0) ⟨s.latest.order, obs⟩

theorem cbw_skip_preserves_reversion_and_verification
    (s : Cell) (m : Bool) (eq : Compare) (actualSink obs : Value)
    (cleanSink : actualSink = obs)
    (noPending : s.pending = false) (noFlight : s.flight = none)
    (noUncert : s.uncertain = false)
    (eqIff : ∀ x y, eq x y = true ↔ x = y) :
    let u := cbwRefresh s actualSink obs false
    (s.base ≠ some obs →
      u.revisit = true ∧ u.base = s.base ∧
      ∀ q : Packet, follow eq u m q = install u m .follow q) ∧
    (s.base = some obs →
      u = s ∧
      (s.revisit = false →
        ∀ q : Packet, q.value = obs → CanSkip eq u q.value) ∧
      (∀ q : Packet, q.value ≠ obs →
        ¬ CanSkip eq u q.value ∧ follow eq u m q = install u m .follow q)) := by
  have cond : actualSink = obs ∧ s.pending = false ∧ s.flight = none ∧
      s.uncertain = false ∧ false = false :=
    ⟨cleanSink, noPending, noFlight, noUncert, rfl⟩
  constructor
  · intro diff
    have hu : cbwRefresh s actualSink obs false = {s with revisit := true} := by
      simp [cbwRefresh, cond, diff]
    simp [hu, follow, CanSkip]
  · intro same
    have hu : cbwRefresh s actualSink obs false = s := by
      simp [cbwRefresh, cond, same]
    refine ⟨hu, ?_, ?_⟩
    · intro clean q qv
      exact ⟨by simpa [hu] using clean, obs, by simpa [hu] using same,
        by rw [qv]; exact (eqIff obs obs).mpr rfl⟩
    · intro q ne
      have nskip : ¬ CanSkip eq (cbwRefresh s actualSink obs false) q.value := by
        rw [hu]
        rintro ⟨_, old, hold, heq⟩
        rw [same] at hold
        cases hold
        exact ne ((eqIff obs q.value).mp heq).symm
      exact ⟨nskip, by simp [follow, nskip]⟩

/-- Per-pass deletion blast-radius gate checked strictly before `dispatchAttempt`,
deriving deletion cost from `packetCost p`. -/
def dispatchAttemptWithPassCap (p : Packet) (passDeleted passLimit : Nat)
    (l : AttemptLedger) : Option AttemptLedger :=
  if passDeleted + packetCost p ≤ passLimit then dispatchAttempt p l
  else none

theorem pass_delete_cap_blocks_excess_before_effect
    (p : Packet) (passDeleted passLimit : Nat) (l : AttemptLedger)
    (wf : LedgerWellFormed l)
    (exceeds : passLimit < passDeleted + packetCost p) :
    dispatchAttemptWithPassCap p passDeleted passLimit l = none ∧
    LedgerWellFormed l ∧
    committedSpend l = l.charged - l.tentative := by
  have hnot : ¬ passDeleted + packetCost p ≤ passLimit := by omega
  exact ⟨by simp [dispatchAttemptWithPassCap, hnot], wf, rfl⟩

theorem dispatch_with_pass_cap_preserves_ledger
    {p : Packet} {passDeleted passLimit : Nat} {l l' : AttemptLedger}
    (wf : LedgerWellFormed l)
    (h : dispatchAttemptWithPassCap p passDeleted passLimit l = some l') :
    passDeleted + packetCost p ≤ passLimit ∧
    LedgerWellFormed l' ∧ committedSpend l ≤ committedSpend l' := by
  unfold dispatchAttemptWithPassCap at h
  split at h
  · rename_i ok
    exact ⟨ok, dispatch_preserves_ledger wf h⟩
  · contradiction

structure SuspectState where
  suspectGen : Option Nat
  removalAuthorized : Bool
  deriving DecidableEq

/-- Absence confirmation rule parameterized by `SourceIdentity.snapshot_atomic_lookup`.
Non-atomic sources require two consecutive negative lookups across strictly increasing
pass generations, with any live observation resetting `suspectGen` to `none`. -/
def observeNonAtomic (snapshotAtomic : Bool) (passGen : Nat)
    (isAbsent : Bool) (s : SuspectState) : SuspectState :=
  if !isAbsent then
    ⟨none, false⟩
  else if snapshotAtomic then
    ⟨none, true⟩
  else
    match s.suspectGen with
    | none => ⟨some passGen, false⟩
    | some g =>
      if g < passGen then ⟨some g, true⟩
      else ⟨some g, false⟩

theorem two_pass_suspect_requires_second_pass (g1 g2 : Nat) :
    let s0 : SuspectState := ⟨none, false⟩
    let s1 := observeNonAtomic false g1 true s0
    let sSame := observeNonAtomic false g1 true s1
    let sLive := observeNonAtomic false (g1 + 1) false s1
    let sAfterLive := observeNonAtomic false (g1 + 2) true sLive
    s1 = ⟨some g1, false⟩ ∧
    sSame.removalAuthorized = false ∧
    sLive = ⟨none, false⟩ ∧
    sAfterLive.removalAuthorized = false ∧
    (g1 < g2 → (observeNonAtomic false g2 true s1).removalAuthorized = true) := by
  refine ⟨rfl, ?_, rfl, rfl, ?_⟩
  · simp [observeNonAtomic]
  · intro hlt
    simp [observeNonAtomic, hlt]

theorem dispute_after_apply_preserves_cell (s : Cell) (p : Packet) (h : s.flight = some p) :
    let u := {advance true s (.receipt p) with revisit := true}
    u.base = s.base ∧ u.revisit = true ∧ u.flight = none ∧
    ∀ (eq : Compare) (q : Packet), follow eq u true q = install u true .follow q := by
  simp [advance, h, follow, CanSkip]

/-- For a positive `follow_every` period `k`, every suffix reaches a participating pass. -/
theorem subpass_recurring (k start : Nat) (hk : 0 < k) :
    ∃ g, start ≤ g ∧ g % k = 0 := by
  let q := (start + k - 1) / k
  refine ⟨q * k, ?_, Nat.mod_eq_zero_of_dvd ⟨q, Nat.mul_comm q k⟩⟩
  have h : start + k - 1 < (q + 1) * k := by
    simpa [q, Nat.mul_comm] using Nat.lt_mul_div_succ (start + k - 1) hk
  rw [Nat.add_mul, Nat.one_mul] at h
  omega

/-- Deferring a changed baseline entry by setting `revisit := true` on a skipped
`follow_every` pass disables suppression until the participating pass consumes it. -/
theorem deferred_follow_preserves_revisit (s : Cell) (m : Bool) (v : Value)
    (eq : Compare) (q : Packet) :
    let u := {s with base := some v, revisit := true}
    u.base = some v ∧ u.revisit = true ∧ ¬ CanSkip eq u q.value ∧
    follow eq u m q = install u m .follow q := by
  simp [CanSkip, follow]

/-! ## Negative executions of the shared reader interface

Each idle suffix can include failed attempts or indefinitely many suppressed
reads. Only the remote event projection is specified in these counterexamples.
-/

def replay (start : Receiver) (event : Nat → Signal) : Nat → Receiver
  | 0 => start
  | i+1 => receive (replay start event i) (event i)

def sharedTrace (start : Packet) (event : Nat → Signal) : Delivery where
  state := replay ⟨start, start⟩ event
  event := event
  initial := Nat.le_refl _
  step _ := rfl

theorem idle_suffix_wrong (d : Delivery) {n : Nat} {x : Value}
    (h : (d.state n).reader.value ≠ x) (idle : ∀ t, n ≤ t → d.event t = .idle) :
    ¬ FG (fun t => (d.state t).reader.value = x) := by
  intro good
  obtain ⟨i, stable⟩ := good
  have wrong : ∀ t, n ≤ t → (d.state t).reader.value ≠ x := by
    intro t nt
    induction nt with
    | refl => exact h
    | @step t nt ih => rw [d.step, idle t nt]; exact ih
  exact wrong (max i n) (by omega) (stable _ (by omega))

def disabledTimer : Delivery := sharedTrace ⟨1, some 1⟩ fun t =>
  if t = 0 then .interfere (some 2) else if t = 1 then .publish else .idle

theorem disabled_timer_stays_wrong :
    ¬ FG (fun t => (disabledTimer.state t).reader.value = some 1) := by
  apply idle_suffix_wrong disabledTimer (n := 2)
  · decide
  · intro t h
    simp [disabledTimer, sharedTrace, show t ≠ 0 by omega, show t ≠ 1 by omega]

def earlyRepair : Delivery := sharedTrace ⟨0, none⟩ fun t =>
  if t = 0 then .apply ⟨1, some 1⟩ else if t = 1 then .publish
  else if t = 2 then .interfere (some 2) else if t = 3 then .publish else .idle

theorem early_repair_can_lose :
    (earlyRepair.state 2).reader.value = some 1 ∧
    ¬ FG (fun t => (earlyRepair.state t).reader.value = some 1) := by
  refine ⟨rfl, ?_⟩
  apply idle_suffix_wrong earlyRepair (n := 4)
  · decide
  · intro t h
    simp [earlyRepair, sharedTrace, show t ≠ 0 by omega, show t ≠ 1 by omega,
      show t ≠ 2 by omega, show t ≠ 3 by omega]

def orphan : Delivery := sharedTrace ⟨0, none⟩ fun t =>
  if t = 0 then .apply ⟨1, some 1⟩ else if t = 2 then .publish else .idle

theorem early_enumeration_misses_orphan :
    (orphan.state 1).winner.value = some 1 ∧ (orphan.state 1).reader.value = none ∧
    ¬ FG (fun t => (orphan.state t).reader.value = none) := by
  refine ⟨rfl, rfl, ?_⟩
  apply idle_suffix_wrong orphan (n := 3)
  · decide
  · intro t h
    simp [orphan, sharedTrace, show t ≠ 0 by omega, show t ≠ 2 by omega]

def blocked : Delivery := sharedTrace ⟨0, some 2⟩ (fun _ => .idle)

theorem permanent_rejection_cannot_repair :
    ¬ FG (fun t => (blocked.state t).reader.value = some 1) :=
  idle_suffix_wrong blocked (n := 0) (by decide) (fun _ _ => rfl)

def contested : Delivery := sharedTrace ⟨0, none⟩ fun t =>
  match t % 4 with
  | 0 => .apply ⟨t+1, some 1⟩
  | 2 => .interfere (some 2)
  | _ => .publish

theorem endless_interference :
    (∀ n, ∃ t, n ≤ t ∧ (contested.state t).reader.value = some 1) ∧
    ¬ FG (fun t => (contested.state t).reader.value = some 1) := by
  constructor
  · intro n
    refine ⟨4*n+1+1, by omega, ?_⟩
    rw [contested.step, contested.step]
    simp [contested, sharedTrace, show (4*n+1)%4 = 1 by omega, show (4*n)%4 = 0 by omega,
      receive]
  · rintro ⟨n, good⟩
    have h := good (4*n+2+1+1) (by omega)
    change (contested.state (4*n+2+1+1)).reader.value = some 1 at h
    rw [contested.step, contested.step] at h
    simp [contested, sharedTrace, show (4*n+2+1)%4 = 3 by omega,
      show (4*n+2)%4 = 2 by omega, receive] at h

theorem constant_digest_misses_edit :
    let s : Cell := install (enroll none) true .follow ⟨1, some 1⟩
    CanSkip (fun _ _ => true) s (some 2) ∧ s.latest.value ≠ some 2 ∧
    (install s true (.forced 1) ⟨2, some 2⟩).pending = true := by
  exact ⟨⟨rfl, some 1, rfl, rfl⟩, by decide, rfl⟩

/-! ## Starting a selected task

Index the backlog on successful service steps, beginning with the one
that selected a pending task. A receipt during a pacing interval also
provides a selection opportunity. No new queue slot can overtake the selected task.
The service assumption concerns the old sends alone. -/

structure SelectedQueue where
  backlog : Nat → Nat
  noGrowth : ∀ i, backlog (i+1) ≤ backlog i
  receipt : ∀ i, 0 < backlog i → ∃ j, i ≤ j ∧ backlog (j+1) < backlog j

theorem selected_queue_drains (s : SelectedQueue) (i : Nat) :
    ∃ j, i ≤ j ∧ s.backlog j = 0 := by
  have mono : ∀ a b, a ≤ b → s.backlog b ≤ s.backlog a := by
    intro a b hab
    induction hab with
    | refl => exact Nat.le_refl _
    | step _ ih => exact Nat.le_trans (s.noGrowth _) ih
  suffices ∀ fuel n, s.backlog n ≤ fuel → ∃ j, n ≤ j ∧ s.backlog j = 0 from
    this _ i (Nat.le_refl _)
  intro fuel
  induction fuel with
  | zero => intro n h; exact ⟨n, Nat.le_refl _, by omega⟩
  | succ k ih =>
    intro n h
    by_cases z : s.backlog n = 0
    · exact ⟨n, Nat.le_refl _, z⟩
    obtain ⟨j, nj, dec⟩ := s.receipt n (by omega)
    have := mono n j nj
    obtain ⟨m, jm, empty⟩ := ih (j+1) (by omega)
    exact ⟨m, by omega, empty⟩

end ZeroCDC.ReadOnly
