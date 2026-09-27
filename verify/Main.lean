import SewersModel

/-!
`sewers-model merge|breaker`: runs the models on the Rust differential
tests' inputs (stdin) and prints what they compute (stdout), in the same
text format as the tests print the Rust's results.

`merge`: blocks of three configs (defaults, task, prepared), one per line;
prints `withDefaults defaults task` and `ownPart prepared task` per block.
A config is `-` (empty) or `;`-separated entries `key=s:value` or
`key=o:ik:v,ik:v`.

`breaker`: `reset failures window cooldown probeTimeout` starts a breaker;
each operation line (`fail run task dag kind now`, `success run task now`,
`release run task now`, `tick now`, `start run task now`, `admits run task`,
`wants now`) prints its result and the state after it.
-/

open Sewers

/-! ## Configs -/

def parseVal (s : String) : Option Env.Val :=
  match s.splitOn ":" with
  | "s" :: rest => some (.str (":".intercalate rest))
  | ["o", ""] => some (.obj fun _ => none)
  | "o" :: rest =>
    let entries := (":".intercalate rest).splitOn "," |>.filterMap fun e =>
      match e.splitOn ":" with
      | [k, v] => some (k, v)
      | _ => none
    some (.obj fun ik => entries.lookup ik)
  | _ => none

/-- A config, and the keys (and map keys) it mentions. -/
def parseConfig (line : String) : Env.Config × List String × List String :=
  if line == "-" then (fun _ => none, [], [])
  else
    let entries := line.splitOn ";" |>.filterMap fun e =>
      match e.splitOn "=" with
      | [k, v] => (parseVal v).map (k, ·)
      | _ => none
    let inner := line.splitOn ";" |>.flatMap fun e =>
      match e.splitOn "=" with
      | [_, v] =>
        if v.startsWith "o:" then
          (v.drop 2).splitOn "," |>.filterMap fun kv =>
            match kv.splitOn ":" with
            | [k, _] => some k
            | _ => none
        else []
      | _ => []
    (fun k => entries.lookup k, entries.map (·.1), inner)

def sortDedup (xs : List String) : List String :=
  (xs.mergeSort (fun a b => decide (a ≤ b))).eraseDups

def showConfig (c : Env.Config) (keys inner : List String) : String :=
  let entries := (sortDedup keys).filterMap fun k =>
    (c k).map fun
      | .str s => s!"{k}=s:{s}"
      | .obj m =>
        let es := (sortDedup inner).filterMap fun ik => (m ik).map (s!"{ik}:{·}")
        s!"{k}=o:{",".intercalate es}"
  if entries.isEmpty then "-" else ";".intercalate entries

partial def merge (lines : List String) (out : Array String) : Array String :=
  match lines with
  | d :: c :: p :: rest =>
    let (dc, dk, di) := parseConfig d
    let (cc, ck, ci) := parseConfig c
    let (pc, pk, pi) := parseConfig p
    let keys := dk ++ ck ++ pk
    let inner := di ++ ci ++ pi
    let line := s!"{showConfig (Env.withDefaults dc cc) keys inner}\t{showConfig (Env.ownPart pc cc) keys inner}"
    merge rest (out.push line)
  | _ => out

/-! ## Breakers -/

def parseKind : String → Option Breaker.Kind
  | "user" => some .user
  | "external" => some .external
  | "timeout" => some .timeout
  | "task" => some .task
  | "unknown" => some .unknown
  | _ => none

def showState (b : Breaker.Breaker) : String :=
  let n := b.failures.length
  match b.state with
  | .closed => s!"closed {n}"
  | .opened u c => s!"open {u} {c} {n}"
  | .halfOpen r t d c => s!"half {r} {t} {d} {c} {n}"

partial def breaker (lines : List String) (s : Breaker.Settings) (b : Breaker.Breaker)
    (out : Array String) : Array String :=
  match lines with
  | [] => out
  | line :: rest =>
    let w := line.splitOn " "
    let n (i : Nat) := (w.getD i "").toNat!
    let emit (result : String) (b' : Breaker.Breaker) :=
      breaker rest s b' (out.push s!"{result} {showState b'}")
    match w with
    | ["reset", _, _, _, _] =>
      breaker rest ⟨n 1, n 2, n 3, n 4⟩ {} out
    | ["fail", r, t, d, k, _] =>
      let (b', x) := Breaker.onFailure s r t d ((parseKind k).getD .unknown) (n 5) b
      emit (toString x) b'
    | ["success", r, t, _] =>
      let (b', x) := Breaker.onSuccess s r t (n 3) b
      emit (toString x) b'
    | ["release", r, t, _] =>
      let (b', x) := Breaker.onRelease r t (n 3) b
      emit (toString x) b'
    | ["tick", _] =>
      let (b', x) := Breaker.tick s (n 1) b
      emit (toString x) b'
    | ["start", r, t, _] => emit "-" (Breaker.startProbe s r t (n 3) b)
    | ["admits", r, t] => emit (toString (Breaker.admits b r t)) b
    | ["wants", _] => emit (toString (Breaker.wantsProbe (n 1) b)) b
    | _ => breaker rest s b (out.push s!"? {line}")

/-! ## Main -/

partial def readLines (h : IO.FS.Stream) (acc : Array String) : IO (Array String) := do
  let line ← h.getLine
  if line.isEmpty then return acc
  readLines h (acc.push (line.dropRightWhile (· == '\n')))

def main (args : List String) : IO UInt32 := do
  let lines := (← readLines (← IO.getStdin) #[]).toList
  let out := match args with
    | ["merge"] => some (merge lines #[])
    | ["breaker"] => some (breaker lines ⟨1, 1, 1, 1⟩ {} #[])
    | _ => none
  match out with
  | some out =>
    for line in out do IO.println line
    return 0
  | none =>
    IO.eprintln "usage: sewers-model merge|breaker < input"
    return 2
