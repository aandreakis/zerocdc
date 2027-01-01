import ZeroCDC.ReadOnlyRecovery

/-!
# Pacing after the final restart

Study one interval of deferred ordinary reads. A protected task or hold
can leave the excluded class only with an empty ordinary queue. Unsent work
can detach and return repeatedly. A reconnect cannot turn a failed
attempt into unsent work. Selection hides the subsequent drain. We assume
that drain respects the receipt or isolation requirement.
-/

namespace ZeroCDC.ReadOnly.Pacing

inductive Queue where
  | protectedWork
  | offline (pages : Nat)
  | ready (pages : Nat)
  | failed (remaining : Nat)

inductive Step : Queue → Queue → Prop where
  | idle (q) : Step q q
  | select (q) : Step q .protectedWork
  | resume : Step .protectedWork (.ready 0)
  | detach (n) : Step (.ready n) (.offline n)
  | attach (n) : Step (.offline n) (.ready n)
  | reject (n) : Step (.ready (n+1)) (.failed n)
  | success (n) : Step (.ready (n+1)) (.ready n)
  | retryReceipt (n) : Step (.failed n) (.ready n)
  | isolate (q) : Step q (.ready 0)

/-- Detachment preserves credit. A failed delivery spends one unit now
and a later matching receipt consumes the other. -/
def credit : Queue → Nat
  | .protectedWork => 0
  | .offline n => 2*n
  | .ready n => 2*n
  | .failed n => 2*n+1

theorem credit_bound {q r : Queue} (s : Step q r) : credit r ≤ credit q := by
  cases s <;> simp [credit] <;> omega

theorem service_decreases {n : Nat} {r : Queue} (s : Step (.ready (n+1)) r)
    (answer : r ≠ .ready (n+1)) (batch : r ≠ .offline (n+1)) : credit r < credit (.ready (n+1)) := by
  cases s <;> simp [credit] at * <;> omega

/-- On any suffix, a positive depth eligible infinitely often gets
a batch result, selection for protected work, or isolation. Losing the
connection before dispatch is a step but does not answer this premise. -/
def Answers (q : Nat → Queue) : Prop :=
  ∀ t n : Nat, (∀ v, t ≤ v → ∃ i, v ≤ i ∧ q i = .ready (n+1)) →
    ∃ i, t ≤ i ∧ q i = .ready (n+1) ∧
      q (i+1) ≠ .ready (n+1) ∧ q (i+1) ≠ .offline (n+1)

structure Route where
  state : Nat → Queue
  step : ∀ t, Step (state t) (state (t+1))
  answer : Answers state

def Contends (r : Route) (t : Nat) : Prop := ∃ n, r.state t = .ready (n+1)

theorem eventually_out (r : Route) (t : Nat) :
    ∃ u, t ≤ u ∧ ∀ v, u ≤ v → ¬Contends r v := by
  have minimum : ∃ u, t ≤ u ∧ ∀ v, t ≤ v → credit (r.state u) ≤ credit (r.state v) := by
    suffices ∀ k i, t ≤ i → credit (r.state i) ≤ k →
        ∃ u, t ≤ u ∧ ∀ v, t ≤ v → credit (r.state u) ≤ credit (r.state v) from
      this _ t (Nat.le_refl _) (Nat.le_refl _)
    intro k
    induction k with
    | zero => intro i ti ci; exact ⟨i,ti,by intros; omega⟩
    | succ k ih =>
      intro i ti ci
      by_cases better : ∃ j, t ≤ j ∧ credit (r.state j) ≤ k
      · obtain ⟨j,tj,cj⟩ := better
        exact ih j tj cj
      · refine ⟨i, ti, ?_⟩
        intro v tv
        have : ¬credit (r.state v) ≤ k := fun le => better ⟨v,tv,le⟩
        omega
  obtain ⟨u,h,least⟩ := minimum
  have stable : ∀ v, u ≤ v → credit (r.state v) = credit (r.state u) := by
    intro v le
    induction le with
    | refl => rfl
    | @step i ui ih =>
      have dec := credit_bound (r.step i)
      have lb := least (i+1) (Nat.le_trans h (Nat.le.step ui))
      exact Nat.le_antisymm (Nat.le_trans dec (Nat.le_of_eq ih)) lb
  apply Classical.byContradiction
  intro forever
  have later (v : Nat) (tv : t ≤ v) : ∃ i, v ≤ i ∧ Contends r i := by
    apply Classical.byContradiction
    exact fun none => forever ⟨v,tv,fun i vi busy => none ⟨i,vi,busy⟩⟩
  obtain ⟨j,uj,n,first⟩ := later u h
  have recurring : ∀ v, u ≤ v → ∃ i, v ≤ i ∧ r.state i = .ready (n+1) := by
    intro v uv
    obtain ⟨i,vi,m,seen⟩ := later v (Nat.le_trans h uv)
    have same := (stable i (Nat.le_trans uv vi)).trans (stable j uj).symm
    rw [seen,first] at same
    simp [credit] at same
    have eq : m = n := by omega
    exact ⟨i,vi,eq ▸ seen⟩
  obtain ⟨i,ui,ready,moved,batch⟩ := r.answer u n recurring
  have s := r.step i
  rw [ready] at s
  have dec := service_decreases s moved batch
  rw [← ready, stable i ui, stable (i+1) (Nat.le.step ui)] at dec
  exact Nat.lt_irrefl _ dec

/-- No eligible nonempty queue remains on a suffix with no new arrivals. -/
theorem finite_wait (rs : List Route) (t : Nat) :
    ∃ u, t ≤ u ∧ ∀ v, u ≤ v → ∀ r ∈ rs, ¬Contends r v := by
  induction rs with
  | nil => exact ⟨t, Nat.le_refl _, by simp⟩
  | cons a rs ih =>
    obtain ⟨u,tu,tail⟩ := ih
    obtain ⟨w,uw,head⟩ := eventually_out a u
    refine ⟨w,by omega,?_⟩
    intro v wv r hr
    rcases List.mem_cons.mp hr with e | mem
    · exact e.symm ▸ head v wv
    · exact tail v (by omega) r mem

/-- The table defers only if some eligible queue is full and every
eligible queue has work. Excluded routes contribute neither test. -/
def Deferred (rs : List Route) (limit t : Nat) : Prop :=
  (∃ r ∈ rs, ∃ n, r.state t = .ready n ∧ limit ≤ n) ∧
  (∀ r ∈ rs, r.state t ≠ .ready 0)

theorem shared_turn (rs : List Route) (limit t : Nat) (positive : 0 < limit)
    (turn : Nat → Prop) (recurs : ∀ v, ∃ i, v ≤ i ∧ turn i) :
    ∃ i, t ≤ i ∧ turn i ∧ ¬Deferred rs limit i := by
  obtain ⟨u,tu,quiet⟩ := finite_wait rs t
  obtain ⟨i,ui,test⟩ := recurs u
  refine ⟨i,Nat.le_trans tu ui,test,?_⟩
  rintro ⟨⟨r,mem,n,ready,full⟩,_⟩
  cases n with
  | zero => omega
  | succ m => exact quiet i ui r mem ⟨m,ready⟩

/-- One unsent page can always be connected when the table tests it,
then disconnect before dispatch. Every ready interval ends promptly. -/
def flicker (i : Nat) : Queue := if i % 2 = 0 then .ready 1 else .offline 1

theorem detach_forever :
    (∀ i, Step (flicker i) (flicker (i+1))) ∧
    (∀ v, ∃ i, v ≤ i ∧ flicker i = .ready 1 ∧ flicker (i+1) = .offline 1) ∧
    ¬Answers flicker := by
  have on (i : Nat) (h : i % 2 = 0) : flicker i = .ready 1 ∧
      flicker (i+1) = .offline 1 := by
    simp [flicker,h, show (i+1) % 2 ≠ 0 by omega]
  have again (v : Nat) : ∃ i, v ≤ i ∧ flicker i = .ready 1 ∧
      flicker (i+1) = .offline 1 := ⟨2*v, by omega, on _ (by omega)⟩
  refine ⟨?_,again,?_⟩
  · intro i
    by_cases h : i % 2 = 0
    · rw [(on i h).1, (on i h).2]
      exact Step.detach 1
    · simp [flicker,h, show (i+1) % 2 = 0 by omega]
      exact Step.attach 1
  · intro fair
    obtain ⟨i,_,_,next,connected⟩ := fair 0 0 (by
      intro v _
      obtain ⟨i,vi,now,_⟩ := again v
      exact ⟨i,vi,now⟩)
    unfold flicker at next connected
    split at next
    · exact next rfl
    · rename_i h
      simp [h] at connected

/-!
## Holding the interrupted acquisition's turn

After the last restart count earlier payloads which can still occupy the
store. No new admissions take the interrupted turn. Each blocked attempt
must retire one payload before retry. A reader can need a fresh membership
reply before the next point lookup. The protected page fits on its own.
-/
inductive Turn where
  | membership (older : Nat)
  | acquire (older : Nat)
  | waiting (extra : Nat)
  | finished

inductive Moves : Turn → Turn → Prop where
  | check (n) : Moves (.membership n) (.acquire n)
  | success (n) : Moves (.acquire n) .finished
  | full (n) : Moves (.acquire (n+1)) (.waiting n)
  | drain (n) : Moves (.waiting n) (.acquire n)
  | recheck (n) : Moves (.waiting n) (.membership n)
  | release (s) : Moves s .finished

def rank : Turn → Nat
  | .membership n => 3*n+2
  | .acquire n => 3*n+1
  | .waiting n => 3*n+3
  | .finished => 0

theorem turn_rank {s t : Turn} (move : Moves s t) (busy : s ≠ .finished) :
    rank t < rank s := by
  cases move
  case release => cases s <;> simp [rank] at * <;> omega
  all_goals simp [rank] <;> omega

theorem turn_ends (q : Nat → Turn)
    (step : ∀ i, q (i+1) = q i ∨ Moves (q i) (q (i+1)))
    (service : ∀ i, q i ≠ .finished →
        ∃ j, i ≤ j ∧ q j ≠ .finished ∧ Moves (q j) (q (j+1))) (start : Nat) :
    ∃ j, start ≤ j ∧ q j = .finished := by
  have zero : ∀ s, rank s = 0 ↔ s = .finished := by
    intro s
    cases s <;> simp [rank] <;> omega
  let queue : SelectedQueue := {
    backlog := fun i => rank (q i)
    noGrowth := by
      intro i
      rcases step i with e | move
      · simp [e]
      have weak : ∀ s t, Moves s t → rank t ≤ rank s := by
        intro s t m
        cases m <;> simp [rank] <;> omega
      exact weak _ _ move
    receipt := by
      intro i pos
      obtain ⟨j,ij,busy,move⟩ := service i (fun e => Nat.ne_of_gt pos ((zero _).mpr e))
      exact ⟨j,ij,turn_rank move busy⟩
  }
  obtain ⟨j,le,empty⟩ := selected_queue_drains queue start
  exact ⟨j,le,(zero _).mp empty⟩

/-!
## Per-route queue capacity and reclamation progress

Each route may carry its own positive ordinary queue limit instead of sharing
one scalar limit across the table. Reclaiming local space requires an actual
row retirement (`after < before`), never a failed send, detach or attach.
-/

def DeferredPer (rs : List (Route × Nat)) (t : Nat) : Prop :=
  (∃ p ∈ rs, ∃ n, p.1.state t = .ready n ∧ p.2 ≤ n) ∧
  (∀ p ∈ rs, p.1.state t ≠ .ready 0)

theorem shared_turn_per (rs : List (Route × Nat)) (t : Nat)
    (positive : ∀ p ∈ rs, 0 < p.2)
    (turn : Nat → Prop) (recurs : ∀ v, ∃ i, v ≤ i ∧ turn i) :
    ∃ i, t ≤ i ∧ turn i ∧ ¬DeferredPer rs i := by
  obtain ⟨u, tu, quiet⟩ := finite_wait (rs.map Prod.fst) t
  obtain ⟨i, ui, test⟩ := recurs u
  refine ⟨i, Nat.le_trans tu ui, test, ?_⟩
  rintro ⟨⟨p, mem, n, ready, full⟩, _⟩
  have pos : 0 < p.2 := positive p mem
  cases n with
  | zero => omega
  | succ m =>
    exact quiet i ui p.1 (List.mem_map.mpr ⟨p, mem, rfl⟩) ⟨m, ready⟩

theorem reclaim_requires_depth_drop (before after : Nat) (cleared : after < before) :
    0 < before ∧ after < before :=
  ⟨by omega, cleared⟩

theorem nonretiring_step_preserves_credit {q r : Queue}
    (noDrop : r = q ∨ (∃ n, q = .offline n ∧ r = .ready n) ∨
      (∃ n, q = .ready n ∧ r = .offline n)) :
    credit r = credit q := by
  rcases noDrop with rfl | ⟨n, rfl, rfl⟩ | ⟨n, rfl, rfl⟩ <;> rfl

end ZeroCDC.ReadOnly.Pacing
