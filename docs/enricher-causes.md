# Causes of disruption

`incidents.extracted_category` holds what caused an incident, as one of the
22 values in `crates/enricher/src/category.rs`. `other` means no known cause:
the text states none, or states one outside the set.

## Where a cause comes from

The stored value is what the operator's text states, read by
`crates/enricher/src/cause.rs` from the stock phrases National Rail notices
use ("a fault with the signalling system", "a broken down train"). In order:

1. The current text's cause.
2. If that names none, or only says who is dealing with it ("the emergency
   services are dealing with an incident"), the newest earlier version that
   does (`incident_history`). Closing notices often drop the cause.
3. Otherwise `other`.

A later text that names a different cause corrects the stored one. The
closing text of a cleared incident is read too, without an extraction.

A cause the notice rules out ("not due to industrial action"), standing
safety advice ("the conductor rail is always live") and place names that hold
a phrase (Birmingham Snow Hill, London Bridge) are skipped.

A live incident's cause is stored with its extraction. While the model is
failing, a new incident has no cause until it recovers or the incident is
cleared.

The model still returns a `category`, but it is never stored: it can name a
cause no version of the text states. It is compared with the text's in
`enricher_cause_readings_total{outcome}`:

| `outcome` | |
|---|---|
| `agreed` | The model and the text agree (or neither has a cause) |
| `overruled` | The text states another cause, which is stored |
| `unstated` | Only the model has a cause: `other` is stored |

Each difference is logged (`cause read from the text`, with `model` and
`stored`). A rise in `unstated` means operators have a new phrase: add it to
`PHRASES`, with a reworded example in the tests, then refill.

The api reads `extracted_category`, to show and filter by the cause. Line
status, history rows, pushes and re-extraction don't, so changing it notifies
nobody and marks nothing as updated.

## Refilling stored incidents

`enricher refill-causes` rereads every stored incident the same way. It calls
no model. Run it once after the release that adds it, after any change to
`PHRASES`, and after the enricher has been rolled back to a version before it
and forward again, because that version stores the model's guesses.

It runs as the enricher role, from the running enricher's pod:

```sh
# 1. Dry run: writes nothing. Read the totals and the "changes by cause" lines,
#    then a sample of the changes to `other` (below).
kubectl -n distant-signal exec deploy/distant-signal-enricher -- \
  /usr/local/bin/enricher refill-causes --dry-run > refill-dry-run.log

# 2. The real run. Keep this file: it is the undo.
kubectl -n distant-signal exec deploy/distant-signal-enricher -- \
  /usr/local/bin/enricher refill-causes > refill.log

# 3. Check: a second dry run reports filled=0, corrected=0, cleared=0
#    (or only incidents that changed meanwhile).
kubectl -n distant-signal exec deploy/distant-signal-enricher -- \
  /usr/local/bin/enricher refill-causes --dry-run | tail -n 1
```

| Total | |
|---|---|
| `examined` | Incidents read |
| `filled` | Nothing or `other` was stored, and the text states a cause |
| `corrected` | The stored cause isn't the one the text states |
| `cleared` | No version states a cause, or the text states one outside the set, so `other` replaces a guess |
| `updated`, `skipped` | Rows written, and rows left alone because they changed after they were read |

`--after ID` resumes from the last logged `cursor`, `--until ID` stops early
for a trial over a slice, and `--batch-size` (200) and `--pause-ms` (100) set
the pace. It is safe beside the running enricher: it holds row locks for one
short statement per batch, and only writes a row that still has the category
and text it read.

Before the real run, read the notices of a sample of the dry run's changes to
`other`. If one states a cause, `PHRASES` is missing it: fix that first.

```sh
grep '"cause change"' refill-dry-run.log | grep '"new":"other"' | shuf -n 20
```

With `RUST_LOG` above `info`, the totals and the `cursor` lines aren't printed.
Prefix the command with `env RUST_LOG=info` if the pod sets it higher.

Each change is printed as a `cause change` line before it is written,
whatever `RUST_LOG` says, and the run stops if it can't print them. Check that
the file is complete: `updated` + `skipped` is the number of its lines.

```sh
grep -c '"cause change"' refill.log
```

### If the connection drops

The run usually stops at its next line, but may carry on for a moment with
nobody keeping its lines.

1. Wait until it has ended. While it runs, this lists its process. Once it
   has ended, this lists nothing and `kubectl` reports exit code 1, which is
   the good result. Repeat it until then.

   ```sh
   kubectl -n distant-signal exec deploy/distant-signal-enricher -- \
     sh -c 'grep -l "refill[-]causes" /proc/[0-9]*/cmdline 2>/dev/null'
   ```

2. Resume after the last `cursor` in the file, into a second file. A run that
   isn't resumed can simply be started again: it writes only what is left.

   ```sh
   kubectl -n distant-signal exec deploy/distant-signal-enricher -- \
     /usr/local/bin/enricher refill-causes --after CURSOR > refill-2.log
   ```

3. Look for lost lines: each incident in `refill-dry-run.log` should be in
   one of the two files, unless it changed meanwhile. For one that is in
   neither, the dry run's line has the old value.

### Undoing it

`--restore` puts the old values back, except where the incident's cause or
text has changed since:

```sh
kubectl -n distant-signal exec -i deploy/distant-signal-enricher -- \
  /usr/local/bin/enricher refill-causes --restore < refill.log
```

With more than one file, restore them one at a time, newest first. A file
from a run that stopped partway lists everything that run wrote, and perhaps
one batch it didn't, which is left alone. Rolling back the image isn't needed
to undo a refill, and an older image doesn't undo one.
