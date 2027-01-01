import ZeroCDC.ReadOnlyRecovery

/-!
A concrete run of the unified delivery model, with no source-log access. Starting
from an empty reader and a live source, each cycle opens a forced read, admits
it, protects the slot, dispatches and applies. Publication follows. The first
reply is lost and the observer transfers the attempt to recovery.
Only the last two transitions change the sink. The same scheduler has
to serve both the scan and the slot, at different phases of the cycle.
-/

namespace ZeroCDC.ReadOnly.Example

def image (n : Nat) : Packet := ⟨n, if n = 0 then none else some 7⟩

def sample (t : Nat) : Sample := ⟨.recover, t-1, some 7⟩

def op (t : Nat) : Op :=
  if t % 6 = 0 then .beginRead .recover
  else if t % 6 = 1 then .record (sample t) (image (t/6+1))
  else if t % 6 = 2 then .protect
  else if t % 6 = 3 then .dispatch
  else if t % 6 = 4 then .pause .idle
  else if t = 5 then .transfer
  else .receipt (image (t/6+1))

def event (t : Nat) : Signal :=
  if t % 6 = 4 then .apply (image (t/6+1))
  else if t % 6 = 5 then .publish
  else .idle

/-- The lost reply leaves a reread and uncertainty mark pending until the
next fresh read discharges both automatically. -/
def localState (t : Nat) : Cell :=
  { enroll none with
    latest := image ((t+4)/6)
    pending := decide (t % 6 = 2 ∨ t % 6 = 3 ∨ (6 ≤ t ∧ t < 8))
    reread := decide (6 ≤ t ∧ t < 8)
    uncertain := decide (6 ≤ t ∧ t < 8)
    armed := decide (t % 6 = 3)
    flight := if 4 ≤ t % 6 then some (image (t/6+1)) else none }

theorem phases (t : Nat) :
    t % 6 = 0 ∨ t % 6 = 1 ∨ t % 6 = 2 ∨ t % 6 = 3 ∨ t % 6 = 4 ∨ t % 6 = 5 := by omega

theorem step (t : Nat) :
    localState (t+1) = advance false (localState t) (op t) := by
  by_cases early : t < 8
  · have : t = 0 ∨ t = 1 ∨ t = 2 ∨ t = 3 ∨ t = 4 ∨ t = 5 ∨ t = 6 ∨ t = 7 := by omega
    rcases this with rfl|rfl|rfl|rfl|rfl|rfl|rfl|rfl <;> rfl
  rcases phases t with h|h|h|h|h|h <;>
    simp [op, localState, advance, install, actionable, sample, enroll, image, h,
      show t ≠ 5 by omega, show 6 ≤ t by omega, show 6 ≤ t+1 by omega,
      early, show ¬t+1 < 8 by omega,
      show (t+1) % 6 = (t % 6 + 1) % 6 by omega] <;>
    first | omega | (simp [show t+1+4 < 6 ↔ t+4 < 6 by omega]; omega)

def reservations : Reservations where
  high t := (t+4)/6
  slot t := if t % 6 = 1 then some (some 7) else none
  keep := by intro t; omega
  bump := by intro t x h; split at h <;> first | contradiction | omega

def delivery : Delivery where
  state t := ⟨image ((t+1)/6), image (t/6)⟩
  event := event
  step := by
    intro t
    unfold event
    split
    · simp [receive, show (t+1+1)/6 = t/6+1 by omega, show (t+1)/6 = t/6 by omega]
    · split
      · simp [receive, show (t+1+1)/6 = (t+1)/6 by omega]
      · simp [receive, show (t+1+1)/6 = (t+1)/6 by omega, show (t+1)/6 = t/6 by omega]
  initial := Nat.le_refl _

def grants : Authority where
  readGrant _ _ := True
  recoveryScope _ := True
  bound _ _ := True
  granted _ _ := True
  safeScope _ _ := False
  spent _ := 0
  limit _ := 0
  durable _ := Nat.le_refl _

theorem read_at {t : Nat} {a : Sample} (h : ReadAt (op t) a) :
    t % 6 = 1 ∧ a = sample t := by
  rcases phases t with e|e|e|e|e|e <;> simp [ReadAt, op, e] at h
  · exact ⟨e, h.symm⟩
  · split at h <;> simp at h

theorem dispatch (t : Nat) : op t = .dispatch ↔ t % 6 = 3 := by
  rcases phases t with h|h|h|h|h|h <;> simp [op, h] <;> split <;> simp

theorem transfer {t : Nat} (h : op t = .transfer) : t = 5 := by
  rcases phases t with e|e|e|e|e|e <;> simp [op, e] at h
  exact h

def run : Run where
  mirror := false
  compare x y := decide (x = y)
  grants := grants
  reservations := reservations
  delivery := delivery
  source _ := some 7
  cell := localState
  op := op
  initial := ⟨none, rfl⟩
  floor := Nat.le_refl _
  step := step
  read := by
    intro t a h
    obtain ⟨e, rfl⟩ := read_at h
    refine ⟨by simp [sample]; omega, ?_, rfl, trivial, ?_, ?_⟩
    · simp [sample, op, show (t-1) % 6 = 0 by omega]
    · intro i b hi hr
      have := (read_at hr).1
      simp [sample]
      omega
    · intro i hi ht
      simp [sample] at hi
      omega
  selected := by intros; trivial
  transfer := by
    intro t h
    obtain rfl := transfer h
    exact ⟨trivial, by decide⟩
  record := by
    intro t a p h
    have e := (read_at (a := a) (t := t) (.inl ⟨p, h⟩)).1
    simp [op, e] at h
    obtain ⟨rfl, rfl⟩ := h
    simp [Reserved, reservations, sample, image, e]
    omega
  skipped := by
    intro t a h
    rcases phases t with e|e|e|e|e|e <;> simp [op, e] at h <;> try (split at h <;> contradiction)
  ready := by
    intro t h
    have e := (dispatch t).mp h
    simp [Ready, localState, e]
    omega
  immutable := by
    intro t p h
    rcases phases t with e|e|e|e|e|e <;> simp [op, e] at h <;> try (split at h <;> contradiction)
  current := by
    intro _ _ _ u _ _ _ _ _
    rcases phases u with e|e|e|e|e|e <;> simp [op, e] <;> split <;> simp
  authorized := by
    intro t p h
    rcases h with ⟨h, rfl⟩ | h
    · have e := (dispatch t).mp h
      simp [Authorized, grants, actionable, localState, image, show ¬t+4 < 6 by omega]
    · rcases phases t with e|e|e|e|e|e <;> simp [op, e] at h <;> try (split at h <;> contradiction)
  original := by
    intro t p h
    simp only [delivery, event] at h
    split at h
    case isFalse => split at h <;> contradiction
    cases h
    refine ⟨t-1, by omega, (dispatch _).mpr (by omega), ?_⟩
    simp [localState, show (t-1+4)/6 = t/6+1 by omega]
  evidence := by
    intro t p h _
    have e : t % 6 = 5 := by
      rcases phases t with e|e|e|e|e|e <;> simp [op, e] at h <;> exact e
    simp [op, e] at h
    split at h <;> try contradiction
    simp only [Op.receipt.injEq] at h
    refine ⟨t-1, by omega, ?_⟩
    simp [delivery, event, show (t-1)%6 = 4 by omega, show (t-1)/6 = t/6 by omega, h]

/-- A single page crosses rank zero at the given phase. -/
def sweep (phase : Nat) (valid : phase < 5) : Sweep where
  cur t := ⟨if t % 6 = phase+1 then 1 else 0, 1⟩
  valid := by intro t; split <;> decide
  step := by
    intro t
    simp [Move, Page, Wrap]
    split <;> split <;> omega
  fair := by
    intro n
    refine ⟨6*n+phase, by omega, Or.inl ?_⟩
    simp [Page, show phase%6 ≠ phase+1 by omega,
      show (6*n+phase+1)%6 = phase+1 by omega]

theorem crossing {p t : Nat} {valid : p < 5} (h : Cross (sweep p valid) 0 t) :
    t % 6 = p := by
  simp [Cross, Page, sweep] at h
  split at h <;> split at h <;> omega

def service : Service run where
  slots := sweep 2 (by decide)
  rank := 0
  cut := 0
  range := by intros; exact Nat.zero_lt_succ 0
  select := by intro t cross _; simp [run, op, crossing cross]
  lineage := by
    intro t _
    rcases phases t with e|e|e|e|e|e <;> simp [run, op, e] <;> split <;> simp
  process := by
    intro n p forever
    have h := forever (6*n) (by omega)
    simp [run, localState] at h
  progress := by
    intro n sends
    obtain ⟨t, nt, sent⟩ := sends (n+6) (by omega)
    refine ⟨t, by omega, sent, ?_⟩
    intro u ht _ h
    have := transfer h
    omega
  recover := by
    intro n obligation
    have h := (obligation (n+8) (by omega)).2.2
    simp [run, localState] at h
    omega
  issue := by
    intro n _
    exact ⟨6*n+3, by omega, (dispatch _).mpr (by omega)⟩
  publish := by
    intro n _
    refine ⟨6*n+5, by omega, ?_⟩
    simp [run, delivery, event, show (6*n+5)%6 = 5 by omega]

def walk : Walk run where
  sweep := sweep 1 (by decide)
  rank := 0
  cut := 0
  range _ _ _ := Nat.zero_lt_succ 0
  page t cross :=
    ⟨sample t, Or.inl ⟨image (t/6+1), by simp [run, op, crossing cross]⟩⟩

theorem recurring :
    Membership (sweep 1 (by decide)) 0 run (fun k => k ≠ .follow) := by
  intro _
  refine ⟨0, walk.range, ?_⟩
  intro t _ cross
  obtain ⟨a, read⟩ := walk.page t cross
  exact ⟨a, read, by rw [(read_at read).2]; simp [sample]⟩

theorem quiet : QuietAfter run (some 7) 0 0 := by
  constructor
  · intro t y _ h
    simp only [run, delivery, event] at h
    split at h <;> first | contradiction | split at h <;> contradiction
  · intro t y _ h
    simp only [run, delivery, event] at h
    split at h <;> first | contradiction | split at h <;> contradiction
  · intro _ _ _ _ _ _ _ before
    omega

theorem inhabited_service :
    ∃ (r : Run) (s : Sweep),
      Nonempty (Service r) ∧ PersistentMember r ∧
      Membership s 0 r (fun k => k ≠ .follow) ∧
      SoundComparisons r ∧ QuietAfter r (some 7) 0 0 ∧
      (∀ t, r.source t = some 7) ∧ (r.delivery.state 0).reader.value = none ∧
      (∀ n, ∃ t, n ≤ t ∧ r.op t = .dispatch) := by
  refine ⟨run, sweep 1 (by decide), ⟨service⟩, .inl ⟨0, fun _ _ => by simp [run]⟩,
    recurring, exact_sound _ rfl, quiet, fun _ => rfl, rfl,
    fun n => ⟨6*n+3, by omega, (dispatch _).mpr (by omega)⟩⟩

/-- One owned rank. The first reply is lost, so the next read must
really discharge a recovery obligation even though the value is unchanged. -/
theorem shared_recovery :
    let r := run
    r.op 5 = .transfer ∧ (r.cell 6).reread = true ∧ (r.cell 8).reread = false ∧
    RecurringRecovery (fun _ => r) (fun i => i = 0) ∧
    FG (fun t => (r.delivery.state t).reader.value = some 7) := by
  let route := fun _ : Nat => run
  let owned := fun i : Nat => i = 0
  have renewal : RecurringRecovery route owned := by
    intro _ _ _ _
    refine ⟨sweep 1 (by decide), ?_⟩
    intro k hk _
    change k = 0 at hk
    subst k
    refine ⟨0, walk.range, ?_⟩
    intro t _ cross
    exact ⟨sample t, Or.inl ⟨image (t/6+1), by simp [route, run, op, crossing cross]⟩, rfl⟩
  exact ⟨rfl, rfl, rfl, renewal, shared_uncertainty_repair route owned renewal
    (i := 0) (k := 0) (u := 5) rfl rfl rfl service.publish (fun _ => service)
    (x := some 7) rfl ⟨0, 0, fun _ _ => rfl, quiet⟩⟩

/-- Change only publication. A stale value arrives after every successful
publication. The same reads and receipts occur, but the reader never settles. -/
def stale (t : Nat) : Signal :=
  if t % 6 = 0 then .late none else event t

def disturbed : Run :=
  { run with
    delivery := sharedTrace (image 0) stale
    floor := Nat.le_refl _
    original := by
      intro t p h
      change stale t = .apply p at h
      unfold stale at h
      split at h
      · contradiction
      · exact run.original t p h
    evidence := by
      intro t p ack flight
      obtain ⟨i, it, apply⟩ := run.evidence t p ack flight
      change event i = .apply p at apply
      refine ⟨i, it, ?_⟩
      change stale i = .apply p
      unfold stale
      split
      · rename_i h
        simp [event, h] at apply
      · exact apply }

def disturbedService : Service disturbed :=
  { service with
    publish := by
      intro n _
      refine ⟨6*n+5, by omega, ?_⟩
      change stale _ = .publish
      simp [stale, event, show (6*n+5)%6 = 5 by omega] }

theorem service_without_quiet :
    Nonempty (Service disturbed) ∧
    Membership (sweep 1 (by decide)) 0 disturbed (fun k => k ≠ .follow) ∧
    (∀ t, disturbed.source t = some 7) ∧
    ¬ FG (fun t => (disturbed.delivery.state t).reader.value = some 7) := by
  refine ⟨⟨disturbedService⟩, ?_, fun _ => rfl, ?_⟩
  · intro _
    exact recurring (.inl ⟨0, fun _ _ => by simp [run]⟩)
  · rintro ⟨n, good⟩
    have h := good (6*n+1) (by omega)
    have late : disturbed.delivery.event (6*n) = .late none := by
      change stale (6*n) = _
      simp [stale]
    dsimp only at h
    rw [disturbed.delivery.step, late] at h
    simp [receive] at h

end ZeroCDC.ReadOnly.Example
