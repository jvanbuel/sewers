/-!
# Environment defaults

A model of `sewers_core::environment` (`with_defaults`, `own_part`) and of
how the scheduler uses it: a task is checked at load time with the
environment filled in, only the task's own part is stored, and the
environment in force at dispatch is filled in again.

A config maps keys to values; a value is a string or a map of strings
(`env`, `labels`). Maps are functions here: the proofs are about what each
key looks up to.
-/

namespace Sewers.Env

/-- A config value: a scalar, or a map (merged key by key). -/
inductive Val where
  | str (s : String)
  | obj (m : String → Option String)

/-- A task's or an environment's settings for one runner. -/
abbrev Config := String → Option Val

/-- `environment::with_defaults`: the task's settings over the defaults;
maps merged key by key, the task's keys winning. -/
def withDefaults (defaults task : Config) : Config := fun k =>
  match task k, defaults k with
  | some (.obj m), some (.obj md) => some (.obj fun ik => (m ik).or (md ik))
  | some v, _ => some v
  | none, dv => dv

/-- `environment::own_part`: of a prepared config, what the task's `raw`
settings had: its keys, and of maps only its own entries. -/
def ownPart (prepared raw : Config) : Config := fun k =>
  match raw k, prepared k with
  | none, _ => none
  | some _, none => none
  | some (.obj m), some (.obj all) =>
      some (.obj fun ik => if (m ik).isSome then all ik else none)
  | some _, some v => some v

/-! ## Properties -/

/-- The task's own scalar settings always win. -/
theorem task_scalar_wins (d c : Config) (k s : String) (h : c k = some (.str s)) :
    withDefaults d c k = some (.str s) := by
  simp [withDefaults, h]

/-- The task's own entries of a map always win. -/
theorem task_entry_wins (d c : Config) (k ik x : String) (m : String → Option String)
    (h : c k = some (.obj m)) (hx : m ik = some x) :
    ∃ m', withDefaults d c k = some (.obj m') ∧ m' ik = some x := by
  unfold withDefaults
  rw [h]
  cases hd : d k with
  | none => exact ⟨m, rfl, hx⟩
  | some dv =>
    cases dv with
    | str s => exact ⟨m, rfl, hx⟩
    | obj md => exact ⟨fun ik => (m ik).or (md ik), rfl, by simp [hx]⟩

/-- What the task doesn't set comes from the environment. -/
theorem defaults_fill_in (d c : Config) (k : String) (h : c k = none) :
    withDefaults d c k = d k := by
  simp [withDefaults, h]

/-- Keeping a map's own entries of the map itself changes nothing. -/
theorem keep_own (m : String → Option String) :
    (fun ik => if (m ik).isSome then m ik else none) = m := by
  funext ik
  cases m ik <;> rfl

/-- Keeping a merged map's own entries gives back the task's map. -/
theorem keep_own_of_merged (m md : String → Option String) :
    (fun ik => if (m ik).isSome then (m ik).or (md ik) else none) = m := by
  funext ik
  cases m ik <;> rfl

/-- Filling in the environment and then taking the task's own part gives
back exactly the task's settings (when `prepare` changes nothing). -/
theorem own_part_of_with_defaults (d c : Config) :
    ownPart (withDefaults d c) c = c := by
  funext k
  unfold ownPart withDefaults
  cases hc : c k with
  | none => rfl
  | some v =>
    cases v with
    | str s =>
      cases hd : d k with
      | none => rfl
      | some dv => cases dv <;> rfl
    | obj m =>
      cases hd : d k with
      | none => simp [keep_own]
      | some dv =>
        cases dv with
        | str s => simp [keep_own]
        | obj md => simp [keep_own_of_merged]

/-- The reason "check at load, fill in at dispatch" is sound: a task stored
after loading under environment `d₁` and dispatched under `d₂` gets the
same settings as if it had been loaded under `d₂`. -/
theorem dispatch_uses_the_current_environment (d₁ d₂ c : Config) :
    withDefaults d₂ (ownPart (withDefaults d₁ c) c) = withDefaults d₂ c := by
  rw [own_part_of_with_defaults]

end Sewers.Env
