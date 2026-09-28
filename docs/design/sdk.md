# SDKs: one spec, generated types, DAG programs

## The problem

DAGs were YAML only. YAML is fine for ten tasks, but people who write
pipelines also want loops ("a task per region"), functions, shared
defaults in their own modules, and an editor that knows every setting.
Tools that start with a configuration language tend to end up adding
general-purpose ones (Dagger went from CUE to Go, Python and TypeScript
SDKs), because that is what their users already write.

Hand-written SDKs in several languages drift: a new runner setting lands in
Rust, and each SDK learns about it when someone notices.

## Decisions

- **One spec: the DAG's JSON Schema, derived from the Rust types**
  (`sewers_core::schema`, with `schemars`). The types that load DAGs are the
  spec, so it can't drift from what sewers accepts. A task's `run` is one of
  the runners' settings, told apart by `type`: each runner describes its own
  (`TaskRunner::config_schema`, derived from its config type), and plugins
  may add a `schema` to their `describe` answer. `sewers schema` prints it
  for the runners at hand; `sdk/schema.json` is the one for the runners that
  come with sewers.
- **Our own small generator** (`sewers-sdkgen`) rather than quicktype,
  datamodel-code-generator or openapi-generator. Those produce classes with
  (de)serialisation code and runtime dependencies, and names we don't
  choose. The schema uses a handful of shapes (records, string enums,
  unions, maps, lists), so reading it into a small model and printing two
  languages is a few hundred lines we control, with no dependencies in the
  output.
- **Structural types, not classes.** TypeScript interfaces and Python
  `TypedDict`s describe the JSON itself: a DAG written as a plain object or
  dict is checked by tsc, mypy and pyright, and there is nothing to
  serialise. Runner functions (`k8s(image=..., namespace=...)`) are generated
  too, for keyword arguments, docs in the editor and a `type` that can't be
  misspelled.
- **A thin hand-written builder** on top (`dag()`, `.task()`, `>>`/`after`,
  partition helpers, durations as `timedelta`): the parts that are about writing code, not
  about the format. It is type-checked against the generated types in the
  tests, so a change to the spec that breaks it fails there.
- **DAG programs, run when the file is loaded.** A DAG file may be a program
  that prints the DAG (`.py` with `python3`, `.ts`/`.js` with `node`, or any
  executable); sewers runs it in the file's directory, with a time limit,
  and reads what it prints as it reads YAML. No new API, no protocol beyond
  "print the JSON", and any language works. The alternative, a build step
  (`sdk build` writing YAML that is committed or deployed), keeps
  interpreters off the scheduler's host, but adds a step to forget and an
  artefact that can go stale; it is still possible (run the program, commit
  its output).

## Costs, and what could be done instead

- **Whoever loads a DAG program needs the interpreter** (and the SDK).
  With `sewers push --api` that is the machine pushing (a CI job), not the
  schedulers' hosts (see [push.md](push.md)); `serve FILE.py` still needs
  them on the scheduler's host.
- **A program runs code at load time**, with the scheduler's user and
  environment, like the plugins. DAG files were already trusted (a `process`
  task runs anything), so this doesn't change who must be trusted, but it
  moves when their code runs.
- **Airflow-style parse loops are possible**: a slow program slows every
  load. There is a 60 s limit; `serve` loads files once, at startup.
- **Output must be deterministic** to keep a DAG's version stable: a program
  that prints the time makes a new version on every load.
- **TypedDicts are checked only by a type checker.** At run time a typo is a
  plain dict key; sewers refuses it when it loads the DAG (every type in
  the format denies unknown fields).
- **Only Python and TypeScript.** Another language is another printer in
  `sewers-sdkgen` (Go structs, say) plus a builder; the protocol is already
  language-neutral.

## Tests

`sewers-core/src/schema.rs` (the schema's shape), `sewers-sdkgen/src/*`
(the model and both printers), `sewers-sdkgen/tests/sdk.rs` (committed
files up to date; example DAGs match the schema and the schema refuses what
sewers refuses; tsc and mypy accept good DAGs and reject misspelled
settings, bad enum values and missing ones; the SDKs' own tests and type
checks; the SDK examples type-check), `sdk/python/tests`,
`sdk/typescript/test`, `sewers-core/src/source.rs` (running programs,
failures, timeouts), and `sewers/tests/cli.rs`
(`dag_programs_are_the_dags_they_print`, `a_broken_dag_program_says_what_it_printed`,
`schema_describes_dags_for_the_runners_at_hand`).

## Idiomatic, not a mirror of the file format

The first versions exposed the file format as it is, which read oddly in
both languages. Since then:

- **No `emit()`.** sewers runs a Python file (not as `__main__`) and takes
  the DAG built at module level, and imports a TypeScript module and takes
  the one it exports (`sewers_core::source`); builders carry a marker for
  it (`__sewers_dag__`, `Symbol.for("sewers.dag")`). One DAG a file.
- **camelCase in TypeScript.** The generated interfaces use `camelCase`,
  and the generator emits a table of each type's fields (name in DAG
  files, and type) that `toWire()` walks to write the file format back,
  so keys of maps (`env`, `labels`) are never renamed, and unions (a
  task's `run`) are told apart by their `type` tag or their keys.
- **Durations.** DAG files take `timeout: 5m` (seconds still work), so the
  SDKs take `timedelta` (Python) and duration strings (both).
- **Required settings by position** in Python (`k8s("image:tag",
  namespace=...)`); TypeScript keeps options objects.
