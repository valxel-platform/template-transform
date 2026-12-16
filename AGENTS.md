# Working on this repo

Built from the Valxel template for a dbt transform (raw reporting tables to marts). README.md explains the design; this file
is what to know before changing it.

## Commands

```bash
uv sync
uv run pytest
uv run transform-dev                              # seed, run, report
uv run transform-check                            # the data-class report
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

Run all of them before you call a change done.

## Where a change goes

| To change | Edit |
| --- | --- |
| Models and their tests | `dbt/models/` |
| The warehouse, readers' schema, retention per mart | `transform.yaml`, read by `transform/config.py` |
| The data-class check | `transform/classes.py` |
| When it runs | `job.yaml`; the run harness is `src/job/` |

## Conventions

- New behavior goes behind the feature's flag: `flags.enabled("<key>", user=...)`.
- Record what the feature's goal counts with `events.record("<event>")` (from `valxel`): categories only, never a person.
- Audit records (`valxel.audit`) carry ids only; never field values.
- No PHI, tokens or message content in logs, spans, events or error reports.
- No model column may carry less than the data it's made from (`transform-check`).
- A run publishes only when every model built and passed its tests.

## Don't edit

- `src/job/flags.py` and `src/job/errors.py`: the platform keeps them exact. Change them in valxel-platform/agentic-sdlc.
- The `valxel` library (audit, events, cohorts, telemetry): a dependency, pinned to one version per
  product in `pyproject.toml`. Change it in valxel-platform/valxel-py.
- `.github/workflows/security.yml`, `.github/scripts/`, `contracts/audit/`, `contracts/events/`:
  managed by the platform.
