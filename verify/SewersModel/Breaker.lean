/-!
# A pool's circuit breaker

A model of `sewers_core::breaker::Breaker`, function by function. Time is
whole seconds (the Rust uses `chrono` instants and clamps durations to
what they can hold; the differential tests stay far from that limit).
-/

namespace Sewers.Breaker

/-- `FailureKind`. -/
inductive Kind where
  | user | external | timeout | task | unknown
  deriving DecidableEq, Repr

/-- Failures that point at what the pool guards. -/
def counts : Kind → Bool
  | .external => true
  | .timeout => true
  | _ => false

/-- `BreakerSettings`. -/
structure Settings where
  failures : Nat
  window : Nat
  cooldown : Nat
  probeTimeout : Nat

/-- `BreakerState`. -/
inductive State where
  | closed
  | opened (reopensAt cooldown : Nat)
  | halfOpen (probeRun probeTask : String) (deadline cooldown : Nat)
  deriving DecidableEq, Repr

/-- `CountedFailure`. -/
structure Failure where
  time : Nat
  dag : String
  kind : Kind
  deriving DecidableEq, Repr

structure Breaker where
  state : State := .closed
  failures : List Failure := []

/-- `MAX_COOLDOWN_SECS`. -/
def maxCooldown : Nat := 3600

/-- However often probes fail, a breaker opens for at most this long. -/
def cap (s : Settings) : Nat := max maxCooldown s.cooldown

/-- The distinct names in a list (a `BTreeSet`'s size in the Rust). -/
def distinct : List String → List String
  | [] => []
  | x :: xs => if x ∈ distinct xs then distinct xs else x :: distinct xs

def «open» (cooldown now : Nat) : Breaker :=
  { state := .opened (now + cooldown) cooldown, failures := [] }

def reopen (s : Settings) (cooldown now : Nat) : Breaker :=
  «open» (min (2 * cooldown) (cap s)) now

def isProbe (b : Breaker) (run task : String) : Bool :=
  match b.state with
  | .halfOpen r t _ _ => r == run && t == task
  | _ => false

/-- A probe that hasn't succeeded by its deadline has failed. -/
def tick (s : Settings) (now : Nat) (b : Breaker) : Breaker × Bool :=
  match b.state with
  | .halfOpen _ _ deadline c => if deadline ≤ now then (reopen s c now, true) else (b, false)
  | _ => (b, false)

def wantsProbe (now : Nat) (b : Breaker) : Bool :=
  match b.state with
  | .opened reopensAt _ => reopensAt ≤ now
  | _ => false

def startProbe (s : Settings) (run task : String) (now : Nat) (b : Breaker) : Breaker :=
  match b.state with
  | .opened _ c => { b with state := .halfOpen run task (now + s.probeTimeout) c }
  | _ => b

def admits (b : Breaker) (run task : String) : Bool :=
  match b.state with
  | .closed => true
  | .opened _ _ => false
  | .halfOpen _ _ _ _ => isProbe b run task

/-- How many failures a set of recent ones is worth: each external one, and
timeouts once per DAG. -/
def weight (fs : List Failure) : Nat :=
  (fs.filter (·.kind == .external)).length
    + (distinct ((fs.filter (·.kind == .timeout)).map (·.dag))).length

def onFailure (s : Settings) (run task dag : String) (k : Kind) (now : Nat) (b : Breaker) :
    Breaker × Bool :=
  match b.state with
  | .closed =>
    if !counts k then (b, false)
    else
      let kept := b.failures.filter (fun f => decide (f.time > now - s.window))
            ++ [{ time := now, dag := dag, kind := k }]
      if weight kept ≥ max s.failures 1 then («open» s.cooldown now, true)
      else ({ b with failures := kept }, false)
  | .halfOpen r t deadline c =>
    if r == run && t == task then
      if counts k || decide (deadline ≤ now) then (reopen s c now, true)
      -- The probe's own fault proves nothing: choose another.
      else ({ b with state := .opened now c }, true)
    else (b, false)
  | .opened _ _ => (b, false)

def onSuccess (s : Settings) (run task : String) (now : Nat) (b : Breaker) : Breaker × Bool :=
  if !isProbe b run task then (b, false)
  else
    let (b', late) := tick s now b
    if late then (b', true) else ({ state := .closed, failures := [] }, true)

def onRelease (run task : String) (now : Nat) (b : Breaker) : Breaker × Bool :=
  match b.state with
  | .halfOpen r t _ c =>
    if r == run && t == task then ({ b with state := .opened now c }, true) else (b, false)
  | _ => (b, false)

/-! ## Properties -/

/-- An open breaker lets nothing through. -/
theorem open_admits_nothing (b : Breaker) (u c : Nat) (h : b.state = .opened u c)
    (run task : String) : admits b run task = false := by
  simp [admits, h]

/-- A half-open breaker lets exactly its probe through. -/
theorem half_open_admits_only_the_probe (b : Breaker) (r t : String) (d c : Nat)
    (h : b.state = .halfOpen r t d c) (run task : String) :
    admits b run task = true ↔ (run = r ∧ task = t) := by
  simp only [admits, isProbe, h, Bool.and_eq_true, beq_iff_eq]
  constructor
  · rintro ⟨rfl, rfl⟩; exact ⟨rfl, rfl⟩
  · rintro ⟨rfl, rfl⟩; exact ⟨rfl, rfl⟩

/-- The cooldown invariant: while not closed, the breaker is open for at
least the configured cooldown and at most the cap. -/
def CooldownOk (s : Settings) (b : Breaker) : Prop :=
  match b.state with
  | .closed => True
  | .opened _ c => s.cooldown ≤ c ∧ c ≤ cap s
  | .halfOpen _ _ _ c => s.cooldown ≤ c ∧ c ≤ cap s

theorem open_ok (s : Settings) (now : Nat) : CooldownOk s («open» s.cooldown now) := by
  simp only [CooldownOk, «open», cap]
  exact ⟨Nat.le_refl _, Nat.le_max_right _ _⟩

theorem reopen_ok (s : Settings) (c now : Nat) (h : s.cooldown ≤ c ∧ c ≤ cap s) :
    CooldownOk s (reopen s c now) := by
  simp only [CooldownOk, reopen, «open», cap] at *
  omega

theorem tick_keeps_cooldown_ok (s : Settings) (now : Nat) (b : Breaker)
    (h : CooldownOk s b) : CooldownOk s (tick s now b).1 := by
  unfold tick
  split
  · rename_i r t d c heq
    split
    · exact reopen_ok s c now (by simpa [CooldownOk, heq] using h)
    · exact h
  · exact h

theorem start_probe_keeps_cooldown_ok (s : Settings) (run task : String) (now : Nat)
    (b : Breaker) (h : CooldownOk s b) : CooldownOk s (startProbe s run task now b) := by
  unfold startProbe
  split
  · rename_i u c heq
    simpa [CooldownOk, heq] using h
  · exact h

theorem on_failure_keeps_cooldown_ok (s : Settings) (run task dag : String) (k : Kind)
    (now : Nat) (b : Breaker) (h : CooldownOk s b) :
    CooldownOk s (onFailure s run task dag k now b).1 := by
  unfold onFailure
  split
  · rename_i heq
    dsimp only
    split
    · exact h
    · split
      · exact open_ok s now
      · simp [CooldownOk, heq]
  · rename_i r t d c heq
    have hc : s.cooldown ≤ c ∧ c ≤ cap s := by simpa [CooldownOk, heq] using h
    split
    · split
      · exact reopen_ok s c now hc
      · simpa [CooldownOk] using hc
    · exact h
  · exact h

theorem on_success_keeps_cooldown_ok (s : Settings) (run task : String) (now : Nat)
    (b : Breaker) (h : CooldownOk s b) : CooldownOk s (onSuccess s run task now b).1 := by
  unfold onSuccess
  split
  · exact h
  · have ht := tick_keeps_cooldown_ok s now b h
    revert ht
    cases tick s now b with
    | mk b' late =>
      intro ht
      cases late
      · simp [CooldownOk]
      · exact ht

theorem on_release_keeps_cooldown_ok (s : Settings) (run task : String) (now : Nat)
    (b : Breaker) (h : CooldownOk s b) : CooldownOk s (onRelease run task now b).1 := by
  unfold onRelease
  split
  · rename_i r t d c heq
    split
    · simpa [CooldownOk, heq] using h
    · exact h
  · exact h

/-- A failure that is the task's own fault never trips a breaker. -/
theorem own_faults_never_trip (s : Settings) (run task dag : String) (k : Kind) (now : Nat)
    (b : Breaker) (h : b.state = .closed) (hk : counts k = false) :
    onFailure s run task dag k now b = (b, false) := by
  simp [onFailure, h, hk]

theorem distinct_all_eq (l : List String) (d : String) (hall : ∀ x ∈ l, x = d)
    (hne : l ≠ []) : distinct l = [d] := by
  induction l with
  | nil => exact absurd rfl hne
  | cons x xs ih =>
    have hx : x = d := hall x (by simp)
    subst hx
    cases xs with
    | nil => simp [distinct]
    | cons y ys =>
      have ih' := ih (fun z hz => hall z (by simp [hz])) (by simp)
      show (if x ∈ distinct (y :: ys) then distinct (y :: ys) else x :: distinct (y :: ys)) = [x]
      rw [ih']
      simp

/-- A set of failures that are all timeouts of one DAG is worth one. -/
theorem weight_of_one_dag (fs : List Failure) (dag : String)
    (hall : ∀ f ∈ fs, f.kind = .timeout ∧ f.dag = dag) (hne : fs ≠ []) :
    weight fs = 1 := by
  have hext : fs.filter (·.kind == .external) = [] := by
    rw [List.filter_eq_nil_iff]
    intro f hf
    simp [(hall f hf).1]
  have hto : fs.filter (·.kind == .timeout) = fs := by
    rw [List.filter_eq_self]
    intro f hf
    simp [(hall f hf).1]
  have hd : distinct (fs.map (·.dag)) = [dag] := by
    apply distinct_all_eq
    · intro x hx
      simp only [List.mem_map] at hx
      obtain ⟨f, hf, rfl⟩ := hx
      exact (hall f hf).2
    · simpa using hne
  simp [weight, hext, hto, hd]

/-- One DAG timing out over and over (maybe just slow itself) can't trip a
breaker that needs two failures or more: timeouts count once per DAG. -/
theorem one_dag_timing_out_never_trips (s : Settings) (run task dag : String) (now : Nat)
    (b : Breaker) (h : b.state = .closed) (hs : 2 ≤ s.failures)
    (hf' : ∀ f ∈ b.failures, f.kind = .timeout ∧ f.dag = dag) :
    let (b', tripped) := onFailure s run task dag .timeout now b
    tripped = false ∧ b'.state = .closed ∧
      ∀ f ∈ b'.failures, f.kind = .timeout ∧ f.dag = dag := by
  have hk : counts .timeout = true := rfl
  simp only [onFailure, h, hk, Bool.not_true, Bool.false_eq_true, if_false]
  have hall : ∀ f ∈ b.failures.filter (fun f => decide (f.time > now - s.window))
      ++ [{ time := now, dag := dag, kind := .timeout }], f.kind = .timeout ∧ f.dag = dag := by
    intro f hf
    simp only [List.mem_append, List.mem_filter, List.mem_singleton] at hf
    rcases hf with ⟨hf, _⟩ | rfl
    · exact hf' f hf
    · exact ⟨rfl, rfl⟩
  have hw := weight_of_one_dag _ dag hall (by simp)
  have : ¬ (weight (b.failures.filter (fun f => decide (f.time > now - s.window))
      ++ [{ time := now, dag := dag, kind := .timeout }]) ≥ max s.failures 1) := by
    rw [hw]; omega
  simp only [this, if_false]
  refine ⟨?_, ?_, ?_⟩ <;> first | trivial | rfl | exact h | exact hall | simpa using hall

/-- Only the probe's events change a breaker that isn't closed. -/
theorem others_leave_it_alone (s : Settings) (run task dag : String) (k : Kind) (now : Nat)
    (b : Breaker) (h : b.state ≠ .closed) (hp : isProbe b run task = false) :
    onFailure s run task dag k now b = (b, false) ∧
      onSuccess s run task now b = (b, false) ∧
      onRelease run task now b = (b, false) := by
  obtain ⟨st, fs⟩ := b
  simp only at h
  cases st with
  | closed => exact absurd rfl h
  | opened u c =>
    refine ⟨?_, ?_, ?_⟩ <;> simp_all [onFailure, onSuccess, onRelease, isProbe]
  | halfOpen r t d c =>
    simp only [isProbe] at hp
    refine ⟨?_, ?_, ?_⟩
    all_goals
      simp only [onFailure, onSuccess, onRelease, isProbe, hp]
      simp

/-- The probe succeeding in time closes the breaker. -/
theorem a_timely_probe_closes (s : Settings) (b : Breaker) (r t : String) (d c now : Nat)
    (h : b.state = .halfOpen r t d c) (hn : now < d) :
    (onSuccess s r t now b).1.state = .closed := by
  have hp : isProbe b r t = true := by simp [isProbe, h]
  have ht : tick s now b = (b, false) := by
    simp [tick, h]; omega
  simp [onSuccess, hp, ht]

/-- A probe's success after its deadline doesn't close the breaker. -/
theorem a_late_probe_doesnt_close (s : Settings) (b : Breaker) (r t : String) (d c now : Nat)
    (h : b.state = .halfOpen r t d c) (hn : d ≤ now) :
    (onSuccess s r t now b).1.state ≠ .closed := by
  have hp : isProbe b r t = true := by simp [isProbe, h]
  have ht : tick s now b = (reopen s c now, true) := by simp [tick, h, hn]
  simp [onSuccess, hp, ht, reopen, «open»]

end Sewers.Breaker
