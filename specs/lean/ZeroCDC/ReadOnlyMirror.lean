import ZeroCDC.ReadOnlyExample

/-!
# An authorized mirror deletion with no source-log access

The remembered key has disappeared at the primary. The sink reader
still shows the old row. The first Follow read reserves a removal. While
that attempt is outstanding, Follow sees absence again and suppresses a
duplicate. The sink then applies, publishes and acknowledges the
original removal.

Keep the key in the walk even after success to exercise exact comparisons.
This is a choice of execution. A key absent on both sides need not remain
in every implementation's inventory.
-/

namespace ZeroCDC.ReadOnly.Mirror

def old : Packet := ⟨0, some 7⟩
def removal : Packet := ⟨1, none⟩
def sample (t : Nat) : Sample := ⟨.follow, t-1, none⟩

def op (t : Nat) : Op :=
  if t % 6 = 0 then .beginRead .follow
  else if t % 6 = 1 then
    if t = 1 then .record (sample t) removal else .suppress (sample t)
  else if t = 2 then .protect
  else if t = 3 then .dispatch
  else if t = 10 then .receipt removal
  else .pause .idle

def localState (t : Nat) : Cell :=
  let first := enroll (some old.value)
  if t < 2 then first else
    { install first true .follow removal with
      pending := decide (t < 4)
      armed := decide (t = 3)
      flight := if 4 ≤ t ∧ t ≤ 10 then some removal else none }

theorem step (t : Nat) : localState (t+1) = advance true (localState t) (op t) := by
  by_cases change : t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 10
  · rcases change with rfl|rfl|rfl|rfl <;> rfl
  have unchanged : localState (t+1) = localState t := by
    unfold localState
    grind
  rw [unchanged]
  unfold op
  grind [advance]

theorem read_at {t : Nat} {a : Sample} : ReadAt (op t) a ↔ t % 6 = 1 ∧ a = sample t := by
  unfold ReadAt op
  grind

theorem pending (t : Nat) : (localState t).pending = true ↔ 2 ≤ t ∧ t < 4 := by
  unfold localState
  grind [enroll]

theorem no_invalidation (t : Nat) : op t ≠ .invalidate := by
  unfold op
  grind

theorem only_attempt {t : Nat} {p : Packet} :
    Attempt (localState t) (op t) p ↔ t = 3 ∧ p = removal := by
  constructor
  · intro h
    have e : t = 3 := by unfold Attempt op at h; grind
    subst t
    exact ⟨rfl, h.elim (fun send => send.2) (by intro retry; contradiction)⟩
  · rintro ⟨rfl, rfl⟩
    exact .inl ⟨rfl, rfl⟩

def reservations : Reservations where
  high t := if t < 2 then 0 else 1
  slot t := if t = 1 then some none else none
  keep := by intro t; split <;> split <;> omega
  bump := by intro t x h; split at h <;> first | contradiction | subst t; decide

/-- Only the designated removal has a successful scope check. The single
unit of allowance is spent at dispatch, before the remote effect. -/
def grants : Authority where
  readGrant _ k := k = .follow
  recoveryScope _ := False
  bound _ p := p = removal
  granted _ p := p = removal
  safeScope t p := t = 3 ∧ p = removal
  spent t := if t ≤ 3 then 0 else 1
  limit _ := 1
  durable := by intro t; split <;> split <;> omega

def event (t : Nat) : Signal :=
  if t = 8 then .apply removal else if t = 9 then .publish else .idle

def delivery : Delivery where
  state t := if t ≤ 8 then ⟨old, old⟩ else if t = 9 then ⟨removal, old⟩ else ⟨removal, removal⟩
  event := event
  step := by
    intro t
    unfold event
    grind [receive]
  initial := Nat.le_refl _

def run : Run where
  mirror := true
  compare x y := decide (x = y)
  grants := grants
  reservations := reservations
  delivery := delivery
  source _ := none
  cell := localState
  op := op
  initial := ⟨some old.value, rfl⟩
  floor := Nat.le_refl _
  step := step
  read := by
    intro t a h
    obtain ⟨e, rfl⟩ := read_at.mp h
    refine ⟨by simp [sample]; omega, ?_, rfl, trivial, ?_, ?_⟩
    · simp [sample, op, show (t-1) % 6 = 0 by omega]
    · intro i b hi hr
      have := (read_at.mp hr).1
      simp [sample]
      omega
    · intro i hi ht
      simp [sample] at hi
      omega
  selected := by
    intro t a h
    rw [(read_at.mp h).2]
    rfl
  transfer := by intro t h; unfold op at h; grind
  record := by
    intro t a p h
    have recd : t = 1 ∧ a = sample 1 ∧ p = removal := by unfold op at h; grind
    obtain ⟨rfl, rfl, rfl⟩ := recd
    exact ⟨⟨rfl, rfl⟩, rfl⟩
  skipped := by
    intro t a h
    obtain ⟨e, rfl⟩ := read_at.mp (.inr h)
    have late : ¬ t < 2 := by unfold op at h; grind
    exact ⟨rfl, by simp [CanSkip, localState, late, install, removal, sample]⟩
  ready := by
    intro t h
    have := (only_attempt.mp (.inl ⟨h, rfl⟩)).1
    subst t
    exact ⟨rfl, rfl, rfl, rfl⟩
  immutable := by intro t p h; unfold op at h; grind
  current := by intro _ _ _ u _ _ _ _ _; exact no_invalidation u
  authorized := by
    intro t p h
    obtain ⟨rfl, rfl⟩ := only_attempt.mp h
    exact ⟨rfl, rfl, rfl, fun _ => ⟨⟨rfl, rfl⟩, by decide, fun _ => by decide, fun h => by contradiction⟩⟩
  original := by
    intro t p h
    have e : t = 8 ∧ p = removal := by simp only [delivery, event] at h; grind
    obtain ⟨rfl, rfl⟩ := e
    exact ⟨3, by decide, rfl, rfl⟩
  evidence := by
    intro t p h _
    have e : t = 10 ∧ p = removal := by unfold op at h; grind
    obtain ⟨rfl, rfl⟩ := e
    exact ⟨8, by decide, rfl⟩

def service : Service run where
  slots := Example.sweep 2 (by decide)
  rank := 0
  cut := 0
  range := by intros; exact Nat.zero_lt_succ 0
  select := by
    intro t cross work
    have := Example.crossing cross
    have := (pending t).mp work
    have : t = 2 := by omega
    subst t
    rfl
  lineage := fun t _ => no_invalidation t
  process := by
    intro n p forever
    have flight := forever n (Nat.le_refl _)
    simp only [run, localState, enroll] at flight
    split at flight
    · contradiction
    split at flight
    · cases flight
      exact ⟨10, by omega, Or.inl rfl⟩
    · contradiction
  progress := by
    intro n sends
    obtain ⟨t, nt, sent⟩ := sends (n + 4) (by omega)
    have := (only_attempt.mp (.inl ⟨sent, rfl⟩)).1
    omega
  recover := by
    intro n forever
    have h := (forever n (Nat.le_refl _)).2.2
    simp [run, localState, install, enroll] at h
    split at h <;> contradiction
  issue := by
    intro n forever
    have := (pending n).mp (forever n (Nat.le_refl _)).1
    exact ⟨3, by omega, rfl⟩
  publish := by
    intro n lag
    by_cases h : n ≤ 9
    · exact ⟨9, h, rfl⟩
    exact False.elim (lag n (Nat.le_refl _) (by
      simp [run, delivery, show ¬n ≤ 8 by omega, show n ≠ 9 by omega]))

def walk : Walk run where
  sweep := Example.sweep 1 (by decide)
  rank := 0
  cut := 0
  range _ _ _ := Nat.zero_lt_succ 0
  page t cross := ⟨sample t, read_at.mpr ⟨Example.crossing cross, rfl⟩⟩

theorem recurring_suppression (n : Nat) :
    ∃ t, n ≤ t ∧ run.op t = .suppress (sample t) ∧ (run.cell t).base = some none := by
  obtain ⟨t, a, _, read, fresh⟩ := fresh_visit walk (n+2)
  obtain ⟨e, rfl⟩ := read_at.mp read
  have later := (run.read t _ read).1
  have skipped : run.op t = .suppress (sample t) := by
    simp [run, op, e, show t ≠ 1 by omega]
  exact ⟨t, by omega, skipped, (skip_covered run skipped (exact_sound run rfl)).2.1⟩

/-- There is no retry or second dispatch. Subsequent comparisons consume
neither another version nor another unit of the removal allowance. -/
theorem charged_once :
    run.mirror = true ∧ run.grants.safeScope 3 removal ∧ run.grants.spent 3 = 0 ∧
    run.grants.spent 4 = run.grants.limit 3 ∧
    ∀ t, 4 ≤ t → run.grants.spent t = 1 ∧ run.reservations.high t = 1 := by
  have charge := every_removal_charged run (i := 3) (p := removal) rfl rfl rfl
  refine ⟨charge.1, charge.2.1, rfl, rfl, ?_⟩
  intro t later
  simp [run, grants, reservations, show ¬t ≤ 3 by omega, show ¬t < 2 by omega]

/-- At suppression the winner and the reader both still disagree with
the primary. After the removal applies and no interfering events remain,
publication converges. The walk continues even after the live winner disappears. -/
theorem inhabited_mirror :
    Nonempty (Service run) ∧ Nonempty (Walk run) ∧ SoundComparisons run ∧
    (∀ t, run.source t = none) ∧ (run.delivery.state 0).reader.value = some 7 ∧
    run.op 1 = .record (sample 1) removal ∧ run.op 3 = .dispatch ∧
    run.mirror = true ∧ Authorized run.grants run.mirror 3 (run.op 3) removal ∧
    run.op 7 = .suppress (sample 7) ∧ (run.cell 8).flight = some removal ∧
    run.delivery.state 8 = ⟨old, old⟩ ∧ run.delivery.event 8 = .apply removal ∧
    run.delivery.state 9 = ⟨removal, old⟩ ∧ run.delivery.event 9 = .publish ∧
    run.delivery.state 10 = ⟨removal, removal⟩ ∧ run.op 10 = .receipt removal ∧
    (run.cell 11).flight = none ∧
    FG (fun t => (run.delivery.state t).reader.value = none) := by
  have checked := run.authorized 3 removal (only_attempt.mpr ⟨rfl, rfl⟩)
  have sound := exact_sound run rfl
  have skip : run.op 7 = .suppress (sample 7) := rfl
  have quiet : QuietAfter run none 0 0 := by
    constructor
    · intro t y _ h
      simp only [run, delivery, event] at h
      split at h <;> first | contradiction | split at h <;> contradiction
    · intro t y _ h
      simp only [run, delivery, event] at h
      split at h <;> first | contradiction | split at h <;> contradiction
    · intro t i a p _ _ rec _
      have e : i = 1 ∧ a = sample 1 ∧ p = removal := by unfold run op at rec; grind
      obtain ⟨_, _, rfl⟩ := e
      rfl
  refine ⟨⟨service⟩, ⟨walk⟩, sound, fun _ => rfl, rfl, rfl, rfl, charged_once.1,
    checked, skip, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, ?_⟩
  exact quiet_winner_converges service.publish (x := none) (start := 0) (cut := 0) (n := 9)
    (fun _ _ => rfl) quiet (Nat.zero_le _) rfl

end ZeroCDC.ReadOnly.Mirror
