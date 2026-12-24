# Azure Arc Run Command driver

A hardened lifecycle driver for Azure Arc Run Command, built around the lessons in [What actually wedges Azure Arc Run Command](https://pshumov.dev/blog/run-command-three-cycle-cliff/).

It treats each host as a queue with budget, cooldown and wedge state instead of a loop over PUTs.

## What it does

- Resolves an Arc machine by name through Azure Resource Graph, then caches the resource id.
- Lists existing run commands and cleans terminal leftovers before a new cycle.
- Uses a fresh command name per cycle, because PUT is create-or-update and a name can collide with a command that is still deleting.
- Enforces a per-host cooldown, a session cycle budget and cohort wedge supervision.
- Polls with ramp-up and classifies the result: `OK`, `SCRIPT_FAILED`, `SCRIPT_TIMEOUT`, `FROZEN`, `WEDGE`, `DEGRADED`, `POLL_EXPIRED`, `EXT_DELETED`, `GONE` or `PUT_FAIL`.
- Sends the ARM PUT with `asyncExecution: true` and polls the instance view, so a long script does not hold the HTTP request open.
- Deletes and verifies the command after terminal state, including the second-delete path for a stuck command.
- Records pickup time and runtime per cycle and prints fleet p50/p90/max.
- Writes an atomic JSON ledger keyed by full ARM resource id.

## Requirements

- Python 3.10 or later, standard library only.
- Azure CLI logged in with access to the target subscriptions. The tool calls `az account get-access-token` and `az graph query`.
- The `DEFAULT_SUB` value in `arc_rc_manager.py` is a placeholder. Pass `--subs <id>` or set it to a real subscription id.

## Usage

```bash
python3 arc_rc_manager.py --subs <subscription-id> status <machine-name>

python3 arc_rc_manager.py --subs <subscription-id> run <machine-name> \
  --script ./check.ps1 --timeout 300 --max-cycles 3 --dry

python3 arc_rc_manager.py --subs <subscription-id> fleet \
  --targets ./targets.example.json --script ./check.ps1 --parallel 10 --max-cycles 3

python3 arc_rc_manager.py --subs <subscription-id> cleanup <machine-name>
python3 arc_rc_manager.py --subs <subscription-id> cleanup <machine-name> --force-nonterminal
python3 arc_rc_manager.py --workdir . metrics
```

`cleanup` deletes terminal leftovers by default and leaves a running command in place. `--force-nonterminal` is the explicit opt-in to delete a command that is still in flight. `--dry` lists the machine and existing commands without a PUT; it still resolves the machine and writes the local ledger.

`--targets` accepts a Resource Graph response (`{ "data": [...] }`) or a list of machine records with `name`, `id`, `resourceGroup`, `status`, `location` and `agentVersion`. `targets.example.json` is a synthetic example; replace it with your own. Duplicate resource ids are ignored; fleet results are keyed by full resource id. `check.ps1` in the examples is the PowerShell script you want to run, not a file in this repository.

The driver is deliberately conservative. A `WEDGE` or `DEGRADED` host has retry blocked for four hours; do not retry it in the same run. A `Running` command past its timeout plus grace is classified as `FROZEN`, not as a handler failure.

## Vocabulary

- `WEDGE`: the command stayed without a start time past the wedge window and starvation extension, so the handler never made progress; retry is blocked for four hours.
- `DEGRADED`: the terminal state has no usable evidence, or the handler returned an unknown execution state.
- `FROZEN`: a `Running` command is past its timeout plus grace.
- `POLL_EXPIRED`: polling gave up without a terminal state.
- `EXT_DELETED`: the run-command resource disappeared while polling.
- `GONE`: the command or machine was already gone when read back.
- `PUT_FAIL`: the ARM PUT was rejected; the cycle is counted and the host is delayed by cooldown.
- `DIVERT`: the host was not attempted because of status, cohort, retry, cap or slot state.

A session is 24 hours. The default cooldown is 60 seconds, and a per-host session budget is counted from completed cycles. The ledger is `arc_budget_ledger.json` under `--workdir`; `--fresh` starts a new session. The runner needs read/write on `Microsoft.HybridCompute/machines/runCommands` and read on the machine, plus Resource Graph query permission. The signed-in identity is whatever `az account get-access-token` returns.

## Tests

```bash
python3 test_arc_rc_manager.py
```

Last run: `45 checks, 0 failed`.

The tests use a fake ARM server and a temporary ledger. They cover the state machine, name allocation, cleanup verification, cached resolution and metrics. Cooldown, session budget, fleet concurrency and the CLI entry points are not covered by the suite.

## Field note

The reasoning behind the state model, the poll ramp, the output budget and the wedge signature is in the [field note](https://pshumov.dev/blog/run-command-three-cycle-cliff/).

## License

MIT
