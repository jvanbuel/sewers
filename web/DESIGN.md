# sewers UI: design

## The world

A sewer gallery, seen from inside, drawn with restraint: the
place is real, not a costume. It is a tool first; the setting lives in
the materials and never in props.

- **The ground**: one solid colour (`--ledge`), no texture. The setting
  is never painted onto the surface; drawn brick and concrete noise were
  tried and read as decoration.
- **The ceiling**: cast iron, with the street grate along its top edge.
- **Enamel plaques**: white on blue with a white rim line, as at the
  junctions of the Paris sewers. Used sparingly: the section you are in,
  and a DAG's name on its own page.
- **The channel**: water along the bottom of every page, standing higher
  the more runs are running. It does not move on its own.

Dark is the sewer unlit; light is the same gallery under the crew's
floodlights. The OS setting picks.

## Accessibility (enforced)

`e2e/a11y.spec.ts` runs axe (WCAG 2.2 A and AA) on every main page, in
both themes, and fails on:

- any violation;
- any text whose contrast axe cannot verify (text over images or
  gradients): every text colour sits on a solid surface;
- anything that animates for more than five seconds (WCAG 2.2.2), except
  the mark of a running task, a status indicator.

Rules that keep it passing:

- Text colours are chosen against the solid surface they sit on
  (`--ledge`, `--slab`, `--iron`, each state's fill).
- States never rely on colour: each has its own mark
  (`StateGlyph.svelte`), on grid covers, graph covers, badges and the
  partition strip.
- Links inside sentences are underlined.
- Targets are at least 24px (the partition strip's cells).
- The graph is Svelte Flow (`@xyflow/svelte`) laid out by dagre
  (`src/lib/flow.ts` only maps tasks and states to nodes and edges);
  each task is a tile like the grid's, and a focusable button. Its box is
  sized from the layout (`graphBox`): full size if it fits, shrunk to fit
  down to 0.8, and past that wider than the page, scrolling sideways
  (natively, so a phone still scrolls the page up and down).
- Reduced motion stills everything.

## Durations in the grid

The grid is a heatmap: a row per task, a column per run (times read
upwards so a column is one tile wide), 24px square tiles. A success is a
plain filled tile with no mark, shaded by how long it took, against the same
task's other runs in view, on a log scale (`durationDepths` in
`src/lib/format.ts`): shallow for its quickest, deep for its slowest, so
drift shows as a row darkening run by run. The scale spans at least a
factor of 4, so jitter stays light. Every other state keeps its drawn
mark on an outlined tile, and the run row's tiles always carry theirs.
In dark mode "deep" is brighter and more saturated. A running task
pulses (grid and graph); reduced motion stills it. The legend under the
grid says so.

## Tokens (`src/app.css`)

| Token | Role |
|---|---|
| `--ledge` | The ground everything stands on |
| `--slab`, `--surface-2` | Panels and tables on the ledge; hover and quiet fills |
| `--text`, `--muted` | Text and secondary text (AA on `--ledge` and `--slab`) |
| `--accent` / `--accent-ink` | Moss green: links, the one primary action, focus |
| `--danger` | Destructive actions and errors |
| `--water`, `--water-glint`, `--sludge`, `--pipe`, `--pipe-bore` | The graph's pipes and the channel |
| `--enamel`, `--enamel-rim`, `--enamel-ink` | Plaques |
| `--iron`, `--iron-2`, `--iron-text`, `--iron-muted`, `--grate` | The ceiling (dark in both lights) |
| `.state-*` (`--state-bg/fg/border`) | Task and run states |
| `--shallow`, `--shallow-edge`, `--deep`, `--deep-ink` | A success's shade, quick to slow |

## Type

- `Big Shoulders Display` 800: page titles; 700 on plaques.
- `Big Shoulders Stencil Display`: the brand only.
- `Public Sans` (16px base): everything else, table headings included.
- `IBM Plex Mono`: identifiers, logs, code. Identifiers are never
  uppercased.

## Controls

Flat, solid, and familiar: inputs on the slab colour with a strong
border, buttons on the quiet fill, the primary action in moss green,
destructive actions with a danger outline (as a quiet link where they
repeat down a table).
