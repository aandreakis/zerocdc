import ZeroCDC.ReadOnlyCoverage
import ZeroCDC.ReadOnlyExample

/-!
# From actual page acquisitions to visible convergence

The source retains its ordinary recovery log. Scanning requires no source-log
access. Fix one key and one route. The same cursor and acquisitions can be
projected onto many such pairs. Successful page transactions apply the
observation for every selected rank. We derive which ranks are selected.

Three premises come from outside the scan. Input lists represent the names
available at acquisition, committed observations have the semantics of Run,
and the route gets turns. Shared readers additionally need an inventory that
can eventually find a persistent winner. The last example separates that
assumption from publication service.
-/

namespace ZeroCDC.ReadOnly.Traversal

open Coverage
variable {r : Run} {k : Nat}

/-- A page's source range and each later point recheck can have different
opening times. The caller chooses whether to suppress an ordinary duplicate.
Run.skipped checks that decision. -/
structure Batch where
  query : Acquisition
  kind : Kind
  opened : Nat → Nat
  skip : Nat → Bool

def Batch.operation (b : Batch) (c : Cursor) (j : Nat) : Op :=
  match b.query.answer c j with
  | none => .pause .unknown
  | some x =>
    let a : Sample := ⟨b.kind, b.opened j, x⟩
    if b.skip j then .suppress a else .record a ⟨b.query.order, x⟩

/-- Only completed transactions appear as openings or pages. All other
steps, including failed acquisitions, leave this particular cursor alone. -/
inductive Event where
  | rest
  | begin (d : Inputs)
  | page (b : Batch)

def Event.available : Event → Inputs
  | .rest => ⟨[], [], [], []⟩
  | .begin d => d
  | .page b => b.query.inputs

def Event.next (c : Cursor) : Event → Cursor
  | .rest => c
  | .begin d => ⟨0, upper d.all⟩
  | .page b => b.query.cut c

def Event.valid (c : Cursor) : Event → Prop
  | .rest => True
  | .begin _ => c.pos = c.top
  | .page b => c.pos < c.top ∧ b.query.complete c = true

structure Passes where
  cur : Nat → Cursor
  action : Nat → Event
  initial : (cur 0).pos ≤ (cur 0).top
  valid : ∀ t, (action t).valid (cur t)
  commit : ∀ t, cur (t+1) = (action t).next (cur t)
  turns : ∀ n, ∃ t, n ≤ t ∧ action t ≠ .rest

theorem progress (p : Passes) {t : Nat} (active : p.action t ≠ .rest) :
    Move (p.cur t) (p.cur (t+1)) := by
  have legal := p.valid t
  rw [p.commit]
  cases e : p.action t with
  | rest => contradiction
  | begin d => exact .inr ⟨by simpa [e, Event.valid] using legal, rfl⟩
  | page b =>
    rw [e] at legal
    exact .inl (page_progress _ _ legal.1)

def Passes.sweep (p : Passes) : Sweep where
  cur := p.cur
  valid := by
    intro t
    induction t with
    | zero => exact p.initial
    | succ t ih =>
      by_cases idle : p.action t = .rest
      · rwa [p.commit, idle]
      rcases progress p idle with ⟨_, le, eq⟩ | ⟨_, eq⟩
      · exact eq.symm ▸ le
      · rw [eq]; exact Nat.zero_le _
  step := by
    intro t
    by_cases idle : p.action t = .rest
    · exact .inl (by rw [p.commit, idle]; rfl)
    · exact .inr (progress p idle)
  fair := by
    intro n
    obtain ⟨t, nt, active⟩ := p.turns n
    exact ⟨t, nt, progress p active⟩

/-- Stuttering at an empty cursor satisfies Wrap syntactically. Get the next
real opening by waiting for the first transaction at the exhausted cursor. -/
theorem opening_after (p : Passes) (n : Nat) :
    ∃ t d, n ≤ t ∧ p.action t = .begin d := by
  obtain ⟨u, nu, endPass⟩ := frozen_pass_ends p.sweep n
  have exhausted : (p.cur u).pos = (p.cur u).top := endPass.1
  apply Classical.byContradiction
  intro no
  have stuck (t : Nat) (ut : u ≤ t) (eq : p.cur t = p.cur u) :
      p.action t = .rest := by
    have legal := p.valid t
    rw [eq] at legal
    cases e : p.action t with
    | rest => rfl
    | begin d => exact False.elim (no ⟨t, d, by omega, e⟩)
    | page b =>
      rw [e] at legal
      exact False.elim (Nat.ne_of_lt legal.1 exhausted)
  obtain ⟨t, ut, active⟩ := p.turns u
  apply active
  apply stuck t ut
  exact since (motive := fun i => p.cur i = p.cur u) rfl
    (fun i ui ih => by rw [p.commit, stuck i ui ih, ih]; rfl) t ut

/-- Each stream supplies its own acquisition time, after the previous commit
on this pass stream. No common source and sink image is needed. -/
structure Clock (p : Passes) where
  atTime : Nat → Nat
  before : ∀ t, p.action t ≠ .rest → atTime t ≤ t
  serial : ∀ i t, i < t → p.action i ≠ .rest → p.action t ≠ .rest → i ≤ atTime t

variable {p : Passes}

theorem eventual_sample (c : Clock p) {P : Nat → Prop} (stable : FG P) :
    FG (fun t => p.action t ≠ .rest → P (c.atTime t)) := by
  obtain ⟨n, hn⟩ := stable
  obtain ⟨i, ni, active⟩ := p.turns n
  exact ⟨i+1, fun t ht live => hn _ (Nat.le_trans ni (c.serial i t ht active live))⟩

/-- A rank is represented in the *input*, before clipping or taking prefixes.
The local lists can also contain a name after both databases have forgotten it.
Only the positive membership direction is needed for discovery. Actual values
and absences must pass the separate authoritative read contract. -/
structure Scanning (p : Passes) (k : Nat) (r : Run) (accept : Kind → Prop) where
  source : Clock p
  target : Clock p
  primary : ∀ t, p.action t ≠ .rest → r.source (source.atTime t) ≠ none →
    k ∈ (p.action t).available.source
  reader : ∀ t, p.action t ≠ .rest → r.mirror = true →
    (r.delivery.state (target.atTime t)).reader.value ≠ none →
    k ∈ (p.action t).available.sink
  /-- The seed flag on a never observed pair represents the whole scope,
  not a locally enumerable record for every possible rank. Once materialized
  each comparison and visit marker participates in the merge. -/
  localKeys : ∀ t, p.action t ≠ .rest →
    ((r.cell t).latest.order ≠ 0 ∨ (r.cell t).base ≠ none) →
    LocalRecords k ⟨r.cell t, p.cur t, false, none⟩ (p.action t).available
  opening : ∀ t b, p.action t = .page b → k ∈ b.query.page (p.cur t) →
    if k ∈ b.query.points (p.cur t) then
      source.atTime t ≤ b.opened k ∧
      (k ∈ b.query.inputs.sink → target.atTime t ≤ b.opened k)
    else source.atTime t = b.opened k
  policy : ∀ t b, p.action t = .page b → accept b.kind
  transaction : ∀ t b, p.action t = .page b → k ∈ b.query.page (p.cur t) →
    r.op t = b.operation (p.cur t) k

/-- For a persistent winner the name must be available to each sufficiently
late opening and page. It can come from the local records even on an
acquisition which misses the row at the reader. -/
def Inventory {accept : Kind → Prop} (scan : Scanning p k r accept) : Prop :=
  r.mirror = true → FG (fun i => (r.delivery.state i).winner.value ≠ none) →
    FG (fun t => p.action t ≠ .rest →
      (r.delivery.state (scan.target.atTime t)).reader.value ≠ none ∨
      k ∈ (p.action t).available.inventory ∨ k ∈ (p.action t).available.revisits)

variable {accept : Kind → Prop}

theorem retained_inventory (scan : Scanning p k r accept)
    (retained : r.mirror = true → FG (fun i => (r.delivery.state i).winner.value ≠ none) →
      FG (fun t => ((r.cell t).latest.order ≠ 0 ∨ (r.cell t).base ≠ none) ∧
        ((∃ x, (r.cell t).base = some (some x)) ∨ (r.cell t).revisit = true))) :
    Inventory scan := by
  intro mirror winner
  obtain ⟨n, keep⟩ := retained mirror winner
  refine ⟨n, fun t nt active => .inr ?_⟩
  obtain ⟨seen, value⟩ := keep t nt
  have localData := scan.localKeys t active seen
  exact value.imp (fun ⟨x, h⟩ => localData.1 x h) localData.2

theorem names_present (scan : Scanning p k r accept) (supply : Inventory scan)
    (member : PersistentMember r) :
    FG (fun t => p.action t ≠ .rest → k ∈ (p.action t).available.all) := by
  rcases member with live | ⟨mirror, winner⟩
  · obtain ⟨cut, after⟩ := eventual_sample scan.source live
    exact ⟨cut, fun t ct active => List.mem_append.mpr (.inl
      (scan.primary t active (after t ct active)))⟩
  · obtain ⟨cut, after⟩ := supply mirror winner
    refine ⟨cut, fun t ct active => List.mem_append.mpr (.inr ?_)⟩
    rcases after t ct active with visible | saved
    · exact List.mem_append.mpr (.inr (scan.reader t active mirror visible))
    · exact List.mem_append.mpr (.inl (List.mem_append.mpr saved))

theorem scope_of_names {cut : Nat}
    (names : ∀ t, cut ≤ t → p.action t ≠ .rest → k ∈ (p.action t).available.all) :
    ∃ u, cut ≤ u ∧ InScope p.sweep k u := by
  obtain ⟨t, d, ct, opening⟩ := opening_after p cut
  have covers (i : Nat) (ci : cut ≤ i) (data : Inputs) (op : p.action i = .begin data) :
      k < (p.cur (i+1)).top := by
    have h := names i ci (by simp [op])
    rw [p.commit, op]
    exact below_upper (by simpa [op, Event.available] using h : k ∈ data.all)
  refine ⟨t, ct, ?_⟩
  intro u tu _
  change k < (p.cur (u+1)).top
  clear ‹Wrap _ _›
  induction tu with
  | refl => exact covers t ct d opening
  | @step i ti ih =>
    cases e : p.action (i+1) with
    | begin data => exact covers (i+1) (Nat.le_trans ct (Nat.le.step ti)) data e
    | rest => rw [p.commit (i+1), e]; exact ih
    | page b => rw [p.commit (i+1), e]; exact ih

/-- A crossing chooses a key from the clipped merge, and only a successful
answer lets the transaction advance. A lookup can return confirmed absence. -/
theorem crossing_read (scan : Scanning p k r accept) {t : Nat}
    (name : p.action t ≠ .rest → k ∈ (p.action t).available.all)
    (cross : Cross p.sweep k t) :
    ∃ a, ReadAt (r.op t) a ∧ accept a.kind := by
  have lo : (p.cur t).pos ≤ k := cross.2.1
  have hi : k < (p.cur (t+1)).pos := cross.2.2
  rw [p.commit] at hi
  cases e : p.action t with
  | rest => rw [e] at hi; exact False.elim ((Nat.not_lt_of_ge lo) hi)
  | begin d => rw [e] at hi; exact False.elim (Nat.not_lt_zero _ hi)
  | page b =>
    have included := name (by simp [e])
    rw [e] at included hi
    have key := crossed_key b.query (p.cur t) included lo hi
    have valid := p.valid t
    rw [e] at valid
    obtain ⟨x, known⟩ := answer_known _ _ valid.2 key
    refine ⟨⟨b.kind, b.opened k, x⟩, ?_, scan.policy t b e⟩
    rw [scan.transaction t b e key]
    simp only [Batch.operation, known]
    split
    · exact .inr rfl
    · exact .inl ⟨_, rfl⟩

/-- A selected absence is backed by a successful primary recheck. The
adapter dates that recheck no earlier than the range and, if the reader
nominated the key, no earlier than that inventory sample. This gives no
guarantee about the value at the subsequent remote effect. -/
theorem confirmed_absence (scan : Scanning p k r accept) {t : Nat} {b : Batch}
    (action : p.action t = .page b) (included : k ∈ b.query.page (p.cur t))
    (absent : b.query.answer (p.cur t) k = some none) :
    k ∈ b.query.points (p.cur t) ∧ b.query.lookup k = some none ∧
    scan.source.atTime t ≤ b.opened k ∧
    (k ∈ b.query.inputs.sink → scan.target.atTime t ≤ b.opened k) ∧
    b.opened k < t ∧ r.source (b.opened k) = none := by
  rcases source_or_lookup b.query (p.cur t) included with ⟨_,direct⟩ | ⟨_,_,point,lookup⟩
  · simp [absent] at direct
  have opened := scan.opening t b action included
  simp only [point, ↓reduceIte] at opened
  have read : ReadAt (r.op t) ⟨b.kind, b.opened k, none⟩ := by
    rw [scan.transaction t b action included]
    simp only [Batch.operation, absent]
    split
    · exact .inr rfl
    · exact .inl ⟨_, rfl⟩
  have fresh := r.read t _ read
  exact ⟨point, lookup.symm.trans absent, opened.1, opened.2, fresh.1, fresh.2.2.1.symm⟩

/-- The recovery projection has the same post-commit cell and cursor as
the local coverage model. Confirmation history and order issuance stay in Run. -/
theorem recovery_commit (scan : Scanning p k r accept) {t : Nat} {b : Batch}
    (action : p.action t = .page b) (mode : b.kind = .recover)
    (included : k ∈ b.query.page (p.cur t)) (s : State)
    (cell : s.cell = r.cell t) (cursor : s.cursor = p.cur t) :
    (commit r.mirror k s b.query).cell = r.cell (t+1) ∧
    (commit r.mirror k s b.query).cursor = p.cur (t+1) := by
  have valid := p.valid t
  rw [action] at valid
  have complete := valid.2
  obtain ⟨x, known⟩ := answer_known _ _ complete included
  have op := scan.transaction t b action included
  have send : b.skip k = false := by
    cases h : b.skip k with
    | false => rfl
    | true =>
      simp [Batch.operation, known, h] at op
      have accepted := (r.skipped _ _ op).1
      simp [mode] at accepted
  simp only [r.step, p.commit t, action, commit, cursor, complete, included, known,
    ↓reduceIte, cell, op, Batch.operation, send, mode]
  exact ⟨rfl, rfl⟩

theorem membership (scan : Scanning p k r accept) (supply : Inventory scan) :
    Membership p.sweep k r accept := by
  intro member
  obtain ⟨cut, names⟩ := names_present scan supply member
  obtain ⟨u, cu, scope⟩ := scope_of_names names
  exact ⟨u, scope, fun t ut => crossing_read scan (names t (Nat.le_trans cu ut))⟩


/-- A succession of different live winners may never stabilize in value.
Once the last delayed absence has passed, publication service nevertheless
gives a permanently live reader. -/
theorem live_visibility {d : Delivery} (service : PublicationService d)
    (drained : FG (fun i => d.event i ≠ .late none))
    (winning : FG (fun i => (d.state i).winner.value ≠ none)) :
    FG (fun i => (d.state i).reader.value ≠ none) := by
  obtain ⟨c, clean⟩ := drained
  obtain ⟨n, live⟩ := winning
  have seen : ∃ i, max n c ≤ i ∧ (d.state i).reader.value ≠ none := by
    apply Classical.byContradiction
    intro no
    obtain ⟨i, ni, pub⟩ := service (max n c) (fun t nt eq =>
      no ⟨t, nt, fun absent => live t (by omega) (eq.symm.trans absent)⟩)
    exact no ⟨i+1, by omega, by rw [d.step, pub]; exact live i (by omega)⟩
  obtain ⟨i, ni, first⟩ := seen
  refine ⟨i, fun t it => ?_⟩
  change (d.state t).reader.value ≠ none
  induction it with
  | refl => exact first
  | @step u iu ih =>
    have next : max n c ≤ u := Nat.le_trans ni iu
    rw [d.step]
    cases e : d.event u with
    | late y =>
      intro absent
      exact clean u (by omega) (e.trans (congrArg Signal.late absent))
    | publish => exact live u (by omega)
    | _ => exact ih

theorem drained_inventory (scan : Scanning p k r accept)
    (publish : PublicationService r.delivery)
    (drained : FG (fun i => r.delivery.event i ≠ .late none)) : Inventory scan := by
  intro _ winner
  obtain ⟨u, after⟩ := eventual_sample scan.target (live_visibility publish drained winner)
  exact ⟨u, fun t ut active => .inl (after t ut active)⟩

theorem shared_scan {route : Run} (scan : Scanning p k route (fun kind => kind ≠ .follow))
    (supply : Inventory scan) (publish : PublicationService route.delivery)
    (service : PersistentMember route → Service route) {x : Value}
    (allowed : actionable route.mirror x = true)
    (suffix : ∃ start cut, (∀ i, start ≤ i → route.source i = x) ∧ QuietAfter route x start cut) :
    FG (fun t => (route.delivery.state t).reader.value = x) :=
  shared_membership_repair route publish service (membership scan supply) allowed suffix


namespace Visit

def names : Inputs := ⟨[0], [0], [0], []⟩

def batch (t : Nat) : Batch :=
  ⟨⟨names, 0, true, fun _ => 7, fun _ => none, t/6+1⟩,
    .recover, fun _ => t-1, fun _ => false⟩

def passes : Passes where
  cur t := ⟨if t % 6 = 1 then 0 else 1, 1⟩
  action t := if t % 6 = 0 then .begin names else if t % 6 = 1 then .page (batch t) else .rest
  initial := by decide
  valid := by
    intro t
    rcases Example.phases t with h|h|h|h|h|h <;> simp [h, Event.valid]
    rfl
  commit := by
    intro t
    rcases Example.phases t with h|h|h|h|h|h <;>
      simp [h, Event.next, show ((t+1)%6 = 1) ↔ (t%6 = 0) by omega]
    all_goals rfl
  turns := by
    intro n
    exact ⟨6*n, by omega, by simp [show 6*n%6 = 0 by omega]⟩

def clock : Clock passes where
  atTime t := t-1
  before := by intros; omega
  serial := by intros; omega

theorem visits {t : Nat} {b : Batch} (e : passes.action t = .page b) :
    t%6 = 1 ∧ b = batch t := by
  simp only [passes] at e
  split at e
  · contradiction
  split at e
  · exact ⟨by assumption, (Event.page.inj e).symm⟩
  · contradiction

def scan : Scanning passes 0 Example.run (fun j => j ≠ .follow) where
  source := clock
  target := clock
  primary := by
    intro t active _
    simp only [passes] at active ⊢
    split <;> try split
    all_goals simp_all [Event.available, batch, names]
  reader := by simp [Example.run]
  localKeys := by
    intro t active _
    simp only [passes] at active ⊢
    split <;> try split
    all_goals simp_all [Event.available, batch, names, LocalRecords]
  opening := by
    intro t b e _
    obtain ⟨_, rfl⟩ := visits e
    simp [batch, clock]
  policy := by
    intro t b e
    obtain ⟨_, rfl⟩ := visits e
    simp [batch]
  transaction := by
    intro t b e _
    obtain ⟨one, rfl⟩ := visits e
    have idx : t / 6 + 1 ≠ 0 := by omega
    simp only [passes, one, ↓reduceIte, Example.run, Example.op, Example.image, idx]
    rfl

theorem actual_recovery :
    PersistentMember Example.run ∧
    Example.run.op 5 = .transfer ∧
    FG (fun t => (Example.run.delivery.state t).reader.value = some 7) := by
  have coverage : Inventory scan := by simp [Inventory, Example.run]
  exact ⟨.inl ⟨0, fun _ _ => by simp [Example.run]⟩, rfl,
    shared_scan scan coverage Example.service.publish
      (fun _ => Example.service) rfl ⟨0, 0, fun _ _ => rfl, Example.quiet⟩⟩

end Visit


/-! ## Delayed publication can hide a winner on every inventory

The primary remains empty. An old sink row is continuously installed.
At every even time we sample an empty reader and then the row is published.
Every odd event is a late *correct* absence. Arbitrarily many such events are
allowed by the unified delivery interface. No attempt is ever outstanding.
-/
namespace Hidden

def delivery : Delivery where
  state t := ⟨⟨0, some 7⟩, ⟨0, if t%2 = 0 then none else some 7⟩⟩
  event t := if t%2 = 0 then .publish else .late none
  step := by
    intro t
    simp [show (t+1)%2 = 0 ↔ t%2 ≠ 0 by omega]
    split <;> simp_all [receive]
  initial := Nat.le_refl _

def run : Run where
  mirror := true
  compare x y := decide (x = y)
  grants := { Example.grants with safeScope := fun _ _ => True, limit := fun _ => 1 }
  reservations := {
    high := fun _ => 0, slot := fun _ => none
    keep := fun _ => Nat.le_refl 0, bump := by simp }
  delivery := delivery
  source _ := none
  cell _ := enroll none
  op _ := .pause .idle
  initial := ⟨none, rfl⟩
  floor := Nat.le_refl _
  step := by intros; rfl
  read := by simp [ReadAt]
  selected := by simp [ReadAt]
  transfer := by simp
  record := by simp
  skipped := by simp
  ready := by simp
  immutable := by simp
  current := by simp [Attempt]
  authorized := by simp [Attempt]
  original := by intro t p; simp [delivery]; split <;> simp
  evidence := by simp

def service : Service run where
  slots := Example.sweep 2 (by decide)
  rank := 0
  cut := 0
  range := by simp [run, enroll]
  select := by simp [run, enroll]
  lineage := by simp [run]
  process := by intro n p held; have := held n (Nat.le_refl _); simp [run, enroll] at this
  progress := by
    intro n sends
    obtain ⟨_, _, dispatch⟩ := sends n (Nat.le_refl _)
    contradiction
  recover := by
    intro n obligation
    have := (obligation n (Nat.le_refl _)).1
    contradiction
  issue := by
    intro n ready
    have := (ready n (Nat.le_refl _)).1
    contradiction
  publish := by
    intro n _
    exact ⟨2*n, by omega, by simp [run, delivery, show 2*n%2 = 0 by omega]⟩

def passes : Passes where
  cur _ := ⟨0, 0⟩
  action t := if t%2 = 0 then .begin ⟨[], [], [], []⟩ else .rest
  initial := Nat.le_refl _
  valid := by intro t; split <;> simp [Event.valid]
  commit := by intro t; split <;> rfl
  turns := by intro n; exact ⟨2*n, by omega, by simp [show 2*n%2 = 0 by omega]⟩

def clock : Clock passes where
  atTime t := t
  before := by intros; omega
  serial := by intros; omega

def scan : Scanning passes 0 run (fun j => j ≠ .follow) where
  source := clock
  target := clock
  primary := by simp [run]
  reader := by intro t; simp [passes, clock, run, delivery]; split <;> simp_all
  localKeys := by simp [run, enroll]
  opening := by intro t b; simp [passes]; split <;> simp
  policy := by intro t b; simp [passes]; split <;> simp
  transaction := by intro t b; simp [passes]; split <;> simp

theorem missed_winner :
    Nonempty (Service run) ∧ PersistentMember run ∧ QuietAfter run none 0 0 ∧
    (∀ t, run.source t = none) ∧ (∀ t, (run.delivery.state t).winner.value = some 7) ∧
    ¬Inventory scan ∧ ¬Membership passes.sweep 0 run (fun j => j ≠ .follow) ∧
    ¬FG (fun t => (run.delivery.state t).reader.value = none) := by
  have winning : FG (fun t => (run.delivery.state t).winner.value ≠ none) :=
    ⟨0, fun _ _ => by simp [run, delivery]⟩
  have member : PersistentMember run := .inr ⟨rfl, winning⟩
  have quiet : QuietAfter run none 0 0 := by
    constructor
    · intro t y _; simp [run, delivery]; split <;> simp
    · intro t y _; simp [run, delivery]; split <;> simp [eq_comm]
    · intro t i a p _; simp [run]
  refine ⟨⟨service⟩, member, quiet, fun _ => rfl, fun _ => rfl, ?_, ?_, ?_⟩
  · intro supply
    obtain ⟨n, h⟩ := supply rfl winning
    have := h (2*n) (by omega)
    simp [run, delivery, passes, scan, clock, Event.available, show 2*n%2 = 0 by omega] at this
  · intro h
    obtain ⟨n, scope, _⟩ := h member
    exact Nat.lt_irrefl 0 (scope n (Nat.le_refl _) ⟨rfl, rfl⟩)
  · rintro ⟨n, h⟩
    have := h (2*n+1) (by omega)
    simp [run, delivery] at this

end Hidden

/-! ## Post-enrollment retained-sample forwarding (Storage::Mirror)

A retained live projection cached at `obsTime` may be forwarded only for an
ordinary post-enrollment admission on a route that is not uncertain, and only
when `obsTime` strictly follows every prior read on that route. It never
satisfies a forced Refresh, a Scheduled sweep, a Recovery or an absence check.
-/
structure ForwardedSample where
  enrolledAt : Nat
  obsTime : Nat
  admitTime : Nat
  prevReadMax : Nat
  kind : Kind
  value : Value
  uncertain : Bool

def ValidForward (f : ForwardedSample) : Prop :=
  f.enrolledAt ≤ f.obsTime ∧
  f.obsTime < f.admitTime ∧
  f.prevReadMax < f.obsTime ∧
  f.kind = .follow ∧
  f.value.isSome = true ∧
  f.uncertain = false

theorem valid_forward_satisfies_timely {f : ForwardedSample} (h : ValidForward f) :
    Timely ⟨f.kind, f.obsTime, f.value⟩ := by
  rw [h.2.2.2.1]
  trivial

theorem valid_forward_not_absence {f : ForwardedSample} (h : ValidForward f) :
    f.value ≠ none := by
  intro e
  have live := h.2.2.2.2.1
  simp [e] at live

theorem valid_forward_strict_order {f : ForwardedSample} (h : ValidForward f) :
    f.obsTime < f.admitTime ∧ f.prevReadMax < f.obsTime ∧ f.enrolledAt ≤ f.obsTime :=
  ⟨h.2.1, h.2.2.1, h.1⟩

end ZeroCDC.ReadOnly.Traversal
