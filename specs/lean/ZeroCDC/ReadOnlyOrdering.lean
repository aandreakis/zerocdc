import Std

/-!
# Read-only delivery, one logical key of one physical route

No source-log access. A natural encodes an injectively represented typed projection.
Absence is a value. Version zero belongs to the pre-enrollment image. In particular
the ordering mechanism below has no special case for equality or absence.
-/

namespace ZeroCDC.ReadOnly

abbrev Value := Option Nat

structure Packet where
  order : Nat
  value : Value
  deriving DecidableEq, Repr

/-- The local high water is durable. A gap can waste arbitrarily many versions.
The timeline includes idle, failed, crash, send and retry events. Only a reservation
can create a fresh packet. Slots abstract the logical contents of the journal. -/
structure Reservations where
  high : Nat → Nat
  slot : Nat → Option Value
  keep : ∀ i, high i ≤ high (i+1)
  bump : ∀ i x, slot i = some x → high i < high (i+1)

def packet (r : Reservations) (i : Nat) (x : Value) : Packet :=
  ⟨r.high (i+1), x⟩

def Reserved (r : Reservations) (i : Nat) (p : Packet) : Prop :=
  r.slot i = some p.value ∧ p.order = r.high (i+1)

theorem since {n : Nat} {motive : Nat → Prop} (base : motive n)
    (succ : ∀ i, n ≤ i → motive i → motive (i+1)) (i : Nat) (h : n ≤ i) : motive i := by
  induction h with
  | refl => exact base
  | step h ih => exact succ _ h ih

theorem high_mono (r : Reservations) {i j : Nat} (h : i ≤ j) : r.high i ≤ r.high j := by
  induction h with
  | refl => exact Nat.le_refl _
  | @step j _ ih => exact Nat.le_trans ih (r.keep j)

theorem reserved_above {r : Reservations} {i : Nat} {p : Packet}
    (hp : Reserved r i p) : r.high i < p.order := by
  rw [hp.2]
  exact r.bump i _ hp.1

theorem reserved_before {r : Reservations} {i j : Nat} {p : Packet}
    (hp : Reserved r i p) (ij : i < j) : p.order ≤ r.high j := by
  rw [hp.2]
  exact high_mono r ij

theorem reservation_order {r : Reservations} {i j : Nat} {p q : Packet}
    (hp : Reserved r i p) (hq : Reserved r j q) (ij : i < j) : p.order < q.order :=
  Nat.lt_of_le_of_lt (reserved_before hp ij) (reserved_above hq)

theorem reservation_unique {r : Reservations} {i j : Nat} {p q : Packet}
    (hp : Reserved r i p) (hq : Reserved r j q) (h : p.order = q.order) :
    i = j ∧ p = q := by
  have eq : i = j := by
    rcases Nat.lt_trichotomy i j with lt | eq | gt
    · have := reservation_order hp hq lt
      omega
    · exact eq
    · have := reservation_order hq hp gt
      omega
  subst j
  have val := Option.some.inj (hp.1.symm.trans hq.1)
  cases p
  cases q
  simp_all

/-- Threats include outstanding publications, delayed effects and persistent
deletion records. Isolated or conclusively drained threats can be left out.
The supplied evidence, including the threat census, must be independent of
a possibly incomplete reader scan. -/
structure Reentry where
  threat : Nat → Nat → Prop
  covered : Nat → Prop
  exclusive : Prop
  upper : Nat
  limit : Nat

def CanReenter (r : Reentry) : Prop :=
  r.exclusive ∧ r.upper < r.limit ∧
  ∀ k v, r.threat k v → r.covered k ∧ v ≤ r.upper

def ReentryIssue (r : Reentry) (k v : Nat) : Prop :=
  CanReenter r ∧ r.covered k ∧ v = r.upper + 1

theorem successor_covers_threats {r : Reentry} {k v : Nat}
    (h : ReentryIssue r k v) : v ≤ r.limit ∧
    ∀ j w, r.threat j w → r.covered j ∧ w < v := by
  obtain ⟨⟨_, room, bound⟩, _, rfl⟩ := h
  refine ⟨room, ?_⟩
  intro j w hw
  have e := bound j w hw
  exact ⟨e.1, Nat.lt_succ_of_le e.2⟩

theorem incomplete_reentry_held {r : Reentry} {j w : Nat} (hj : r.threat j w)
    (missing : ¬ r.covered j ∨ r.upper < w) (k v : Nat) : ¬ ReentryIssue r k v := by
  intro h
  have e := h.1.2.2 j w hj
  exact missing.elim (fun m => m e.1) (fun m => Nat.not_lt.mpr e.2 m)

structure Receiver where
  winner : Packet
  reader : Packet
  deriving DecidableEq

/-- A new winning effect is separate from publication to the named reader.
A lost response has no remote transition. Unified delivery models arbitrary
independent effects and late publications explicitly unless excluded by
`QuietAfter`. -/
inductive Signal where
  | idle
  | apply (p : Packet)
  | publish
  | interfere (x : Value)
  | late (x : Value)
  deriving DecidableEq

def receive (s : Receiver) : Signal → Receiver
  | .idle => s
  | .apply p => {s with winner := p}
  | .publish => {s with reader := s.winner}
  | .interfere x => {s with winner := ⟨0, x⟩}
  | .late x => {s with reader := ⟨0, x⟩}

structure Delivery where
  state : Nat → Receiver
  event : Nat → Signal
  step : ∀ i, state (i+1) = receive (state i) (event i)
  initial : (state 0).reader.order ≤ (state 0).winner.order

/-- Being permanently unpublished is ruled out only for a reader which
continuously lags. An acknowledgment need not be a visibility barrier. -/
def PublicationService (d : Delivery) : Prop :=
  ∀ n, (∀ t, n ≤ t → (d.state t).reader.value ≠ (d.state t).winner.value) →
    ∃ t, n ≤ t ∧ d.event t = .publish

def FG (p : Nat → Prop) : Prop := ∃ n, ∀ t, n ≤ t → p t

/-- A stale publication is interference independently of any effect. -/
def NoBadPublication (d : Delivery) (x : Value) (n : Nat) : Prop :=
  ∀ t y, n ≤ t → d.event t = .late y → y = x

theorem publication_converges (d : Delivery)
    (service : PublicationService d) {x : Value} {n : Nat}
    (winner : ∀ t, n ≤ t → (d.state t).winner.value = x)
    (clean : NoBadPublication d x n) :
    FG (fun t => (d.state t).reader.value = x) := by
  have first : ∃ i, n ≤ i ∧ (d.state i).reader.value = x := by
    apply Classical.byContradiction
    intro missing
    obtain ⟨t, ht, e⟩ := service n (by
      intro t ht h
      exact missing ⟨t, ht, h.trans (winner t ht)⟩)
    apply missing
    refine ⟨t+1, by omega, ?_⟩
    rw [d.step, e]
    exact winner _ ht
  obtain ⟨i, ni, hi⟩ := first
  refine ⟨i, ?_⟩
  intro t it
  induction it with
  | refl => exact hi
  | @step t it ih =>
    have nt := Nat.le_trans ni it
    rw [d.step]
    cases he : d.event t with
    | publish => exact winner _ nt
    | late y => exact clean t y nt he
    | _ => exact ih

/-- Waiting across idle steps after a timeout never prevents a delayed packet
from winning at the receiver. -/
theorem timeout_does_not_fence (s : Receiver) (p : Packet) (delay : Nat)
    (h : s.reader.order ≤ s.winner.order) :
    ∃ d : Delivery,
      d.state 0 = s ∧
      (∀ t, t < delay → d.event t = .idle) ∧
      d.event delay = .apply p ∧
      (d.state (delay + 1)).winner = p := by
  refine ⟨{
    state := fun t => if t ≤ delay then s else receive s (.apply p)
    event := fun t => if t = delay then .apply p else .idle
    step := by
      intro i
      by_cases lt : i < delay
      · simp [show i ≤ delay by omega, show i + 1 ≤ delay by omega,
          show i ≠ delay by omega, receive]
      · by_cases eq : i = delay
        · subst i; simp [show ¬ delay + 1 ≤ delay by omega]
        · simp [show ¬ i ≤ delay by omega, show ¬ i + 1 ≤ delay by omega, eq, receive]
    initial := by simp [h]
  }, by simp, ?_, by simp, by simp [show ¬ delay + 1 ≤ delay by omega, receive]⟩
  intro t ht
  simp [show t ≠ delay by omega]

theorem delayed_publication_regresses (s : Receiver) (x : Value) (h : x ≠ s.reader.value) :
    (receive s (.late x)).winner = s.winner ∧
    (receive s (.late x)).reader.value ≠ s.reader.value := ⟨rfl, h⟩

end ZeroCDC.ReadOnly
