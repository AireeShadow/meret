# Auto-tagging

Two passes write tags, and they are deliberately separate. The **metadata pass**
(`meret autotag`) reads nothing but `files.metadata` — no disk, no EXIF re-read, no
model runtime. The **AI pass** (`meret aitag`) asks a detector what is in a picture and
writes that answer into the metadata first, so the rules read it as ordinary facts.

This document covers the rule language, which both passes share, and then each pass.

## Why rules are a file, not the config

Rules are a list of lists. The settings dialog shows exactly one widget per config
field — a checkbox, a spin box, a drop-down or a path — and a rules table is not
something a form row can hold. `test_every_config_field_has_a_widget` is what settled
that argument: a field without a widget is a setting the dialog silently cannot change.

So the config holds the policy (`enabled`, `only_untagged`, `root`, `rules_file`) and
the file holds the rules. Nine rules ship with meret, used **only** when nothing is
configured: a configured file that is missing stays missing, with a warning. Falling
back to a default policy would tag a library nobody asked it to tag.

## Facts

`build_facts()` flattens the metadata into dotted keys and adds what can be derived:

| Fact | Where it comes from |
|------|---------------------|
| `exif.Make`, `tags.artist`, `creation_time` | nested dicts in the metadata |
| `type`, `filename`, `stem`, `extension` | the entry itself |
| `orientation`, `aspect`, `megapixels` | width and height |
| `duration_s`, `duration_min` | duration |
| `year` | EXIF date, then `creation_time`, then the file mtime |
| `detect.*` | what the AI pass wrote — see below |

Lists (`streams`) are dropped: a condition over a list has no single answer. Strings
are stripped, so a padded `"Canon "` becomes `camera/Canon` and not `camera/Canon `.

## Conditions

`field`, `op`, `value`, and `ci` (case folding, on by default — tag names are often
Cyrillic, so it is `casefold()`, not `lower()`).

| Operators | Note |
|-----------|------|
| `eq ne` | case-folded strings |
| `in not_in` | membership in a list |
| `contains startswith endswith` | substring and prefix/suffix |
| `regex` | `re.search` with `IGNORECASE`; a bad pattern logs and never matches |
| `gt gte lt lte` | floats; a fact that is not a number never matches |
| `exists missing` | presence, not value |

`match = "all"` (default) or `"any"` per rule, `colour` is optional, and `enabled` lets
a rule be parked without deleting it. Operators are a dispatch table in code, one row
each, so adding one is a row and not another `if`.

## Templates and the root

`{field}` in a tag is filled from the facts. **A rule whose placeholder has no value is
skipped** — `camera/{exif.Make}` never produces a bare `camera/`, which would then be
cleaned up by `tag-prune` and blamed on the user.

`autotag.root` (default `metadata`) is the parent every produced tag is filed under, so
auto-tags never mix with hand-made ones at the top of the tree. An empty root files them
bare, and a rule that already spells the root out is not prefixed twice — both spellings
of the same rule agree. The AI pass has its own root (`aitag.root`, default `ai`): what a
file says about itself and what a model saw in it are two different claims.

## The second pass: AI auto-tagging

`meret aitag` runs a detector, writes what it found into `files.metadata` under `detect`,
and then plans tags with the very same rule engine. The two halves meet in one line: the
detection block is put into the entry *before* the rules run, so `detect.cat` is an
ordinary fact and the matcher needs no knowledge of models at all.

Three keys per label, because they answer three different questions:

| Fact | Meaning |
|------|---------|
| `detect.cat` | the best confidence for that label — "is there a cat, how sure" |
| `detect.cat.count` | how many — "one cat" and "a crowd of cats" are different tags |
| `detect.classes` | every label as one comma-separated string, for `contains` |

The model does not decide anything. It reports a confidence; a **rule** decides where the
line is (`detect.cat gte 0.5`). Keeping the two apart is what lets a user move the
threshold without touching the checkpoint, and change the checkpoint without rewriting
the rules.

### The cache

Inference is the most expensive thing meret does, so a block is written once and trusted
until something invalidates it. The block carries its own record:

- `model` — which checkpoint answered. A different one re-runs.
- `mtime` — which version of the file was read. A changed file re-runs.
- `spec` — the fingerprint of the group definitions (below). An edited group re-runs.

Anything else is skipped; `--force` overrides. A detector that could not answer writes
**no** block, so an unreadable file is asked about again next time instead of being
remembered as "nothing found".

### Backends

A detector is anything that turns a path into a list of `Detection`s and is registered
under a name. `yolo` is the one that ships; `ultralytics` is an extra
(`pip install 'meret[ai]'`) and is imported on first use, so `core` stays importable
without torch. A missing package is reported before the first file, not during the run.

The class names come from the checkpoint, not from the config: a custom model with three
classes of your own needs no code and no table — only rules that mention them.

## Groups

A group is a named set of labels counted together. It is the whole boolean layer: five
facts, and the existing operators do the rest.

```toml
[[groups]]
name = "body"
labels = ["face", "breasts", "pussy"]
threshold = 0.5
```

| Fact | Meaning |
|------|---------|
| `detect.group.body.count` | how many of the group's labels cleared the threshold |
| `detect.group.body.any` | 1 when at least one did |
| `detect.group.body.all` | 1 when every one did |
| `detect.group.body.only` | 1 when exactly one did |
| `detect.group.body.labels` | what fired, comma-separated and sorted — for `contains` |

Flags are **`1` and `0`, not `true` and `false`.** The numeric operators reject a bool as
"not a number", so `gte 1` on a real bool would never match; an integer answers `eq 1` and
`gte 1` both, which is what a rule wants to write.

`threshold` belongs to the group and not to `[detector]`. A group asks "how many of these
were there" and wants to be sensitive; a rule asks "is it worth a tag" and wants to be
precise. One number for both is how a library ends up with too many tags and too few at
the same time.

The classic use — one subject is one tag, several subjects is one tag plus a summary:

```toml
[[rules]]
tag = "face"

[[rules.conditions]]
field = "detect.face"
op = "gte"
value = 0.5

[[rules]]
tag = "full_view"

[[rules.conditions]]
field = "detect.group.body.count"
op = "gte"
value = 2
```

The two rules are independent, not exclusive: one model firing gives its own tag and
silences the other, several firing give theirs plus the summary. "Only this one and
nothing else" is a second condition in the same rule —
`detect.group.body.count eq 1` — not a different mechanism.

## Running

```bash
meret autotag --dry-run --limit 50    # what would change, nothing written
meret autotag                         # the whole library
meret autotag --rules ~/Media/rules.toml --root library --only-untagged

meret aitag --dry-run                 # ask the detector, write nothing
meret aitag                           # detect and tag
meret aitag --force                   # re-run the detector on everything
meret aitag --rules ~/Media/ai.toml   # a file with a [detector] section
```

`AutoTagger.run()` walks `repo.iter_files()`, plans the tags for each entry and writes
them. Three things in it are load-bearing:

- **The total is counted up front** (`repo.count_files()`, or `len(paths)` when a scan
  narrows the walk), because a progress bar without a total stays in its busy state and
  reads as "nothing is happening" while the run works.
- **`should_stop()` is asked before each file**, so a cancel lands on a file boundary
  and every processed file is fully tagged. The result reports `interrupted`.
- **Writes go through `repo.add_tags()`**, one transaction per file. `add_tag()` opens a
  connection and commits per call — right for a GUI where each call arrives on a
  different thread, catastrophic for a batch: a 10 000-file library with three tags each
  was 30 000 connections and 30 000 commits, each waiting on fsync.

`plan()` skips tags the file already has, comparing the **final** path with the root
included — otherwise `--root` would change what gets written while the "already tagged"
check looked at a different name, and a second run would add duplicates.

`AiTagger.run()` has the same shape on purpose — the same total, the same `should_stop`,
the same progress callback — so the progress window and its Cancel button work for both
passes unchanged. It differs in one place: metadata is saved **before** the tags are
added, because a repository that writes the whole file row would otherwise carry the
just-added tags away with it.

## Front-ends

The CLI runs both passes directly. The TUI shells out to `meret autotag` and
`meret aitag` (same policy, one place), and the window runs both on the task pool with a
progress dialog and a Cancel button. All three read the same config and the same rules
file, and `a` / `A` in the TUI — metadata, then detector — is the whole difference
between the two.
