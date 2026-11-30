"""What a detector is, independent of which model answers.

`core` never imports a model library: a detector is anything that turns one file into
a list of `Detection`s and is registered under a name. The YOLO backend is one
implementation and lives in `meret/core/detectors/yolo.py`, which imports
`ultralytics` inside the function that needs it.

Detections reach the rule engine as metadata, not as a new operator. `facts()` writes
flat keys under `detect`, and the existing fact builder already flattens one level of
a nested dict, so `detect.cat` is an ordinary fact and the rule language needs no
knowledge of models at all.
"""

import importlib
import logging
from collections.abc import Callable, Iterable
from typing import Protocol, runtime_checkable

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

#: Metadata key the detections are stored under, and the prefix of every fact.
DETECT_KEY = "detect"


class Detection(BaseModel):
    """One thing a model found in one file.

    `label` is whatever the model calls it — a COCO name (`person`), a class of a
    custom checkpoint (`crack`), anything. `confidence` is the model's own score and is
    kept on purpose: a rule decides where the line is instead of trusting the model's
    default threshold.
    """

    label: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    box: tuple[float, float, float, float] | None = None


class DetectionGroup(BaseModel):
    """A named set of labels, counted together.

    The rule language can already say "this label fired". A group is what lets it say
    "two of these three fired" without writing every combination out — and that is the
    whole boolean layer: `count`, `any`, `all`, `only`, plus the labels that fired as one
    comma-separated string.

    `threshold` is per group on purpose. A face is recognisable at 0.5 and a cropped one
    at 0.3; one number for the whole file would force the loosest of them everywhere.
    """

    name: str = Field(min_length=1)
    labels: list[str] = Field(min_length=1)
    threshold: float = Field(default=0.5, ge=0.0, le=1.0)


@runtime_checkable
class Detector(Protocol):
    """A named source of detections.

    `name` goes into the stored block, so a library tagged by two models can be told
    apart — and a re-run knows whether the boxes on disk came from the checkpoint that
    is configured now.
    """

    name: str

    def detect(self, path: str) -> list[Detection] | None:
        """Every object this model found in `path`, above its own threshold.

        An empty list is an answer: the model looked and found nothing, and that answer
        is worth caching. None is the absence of an answer — an unreadable file, a
        decoder that gave up, a GPU out of memory — and the two must not be confused,
        because only one of them is worth asking again.
        """
        ...


#: Backend name -> factory. `register` is the only way in, so a missing backend is a
#: clear "unknown detector" instead of an ImportError three frames down.
_FACTORIES: dict[str, Callable[..., Detector]] = {}

#: Backends that ship with meret, imported only when someone asks for one by name.
_BUILTIN: dict[str, str] = {"yolo": "meret.core.detectors.yolo"}


def register(name: str, factory: Callable[..., Detector]) -> None:
    """Make a backend available under `name` (the value of `[detector] backend`)."""
    _FACTORIES[name.casefold()] = factory


def known_backends() -> list[str]:
    """Every registered backend name, sorted — what an error message lists."""
    return sorted(set(_FACTORIES) | set(_BUILTIN))


def create_detector(backend: str, **options: object) -> Detector:
    """Build the detector named `backend`, passing `options` to its factory.

    A built-in backend is imported on first use, which is what keeps `ultralytics` out
    of the import graph of everything that merely has a rules file.
    """
    key = backend.casefold()
    if key not in _FACTORIES and key in _BUILTIN:
        importlib.import_module(_BUILTIN[key])
    if key not in _FACTORIES:
        raise ValueError(
            f"unknown detector backend {backend!r}; known: {', '.join(known_backends())}"
        )
    return _FACTORIES[key](**options)


def facts(
    detections: Iterable[Detection],
    model: str = "",
    stamp: object = None,
    groups: Iterable[DetectionGroup] = (),
) -> dict[str, object]:
    """Detections as flat metadata keys, ready for the fact builder to flatten.

    Three keys per label, because they answer three different questions:

    - `cat`         the best confidence for that label — "is there a cat, how sure"
    - `cat.count`   how many — "one cat" and "a crowd of cats" are different tags
    - `classes`     the labels as one comma-separated string, so `contains` works

    And four keys per group, which is where the boolean logic lives: `count` is how many
    of the group's labels cleared the group's threshold, `any` and `all` are the two ends
    of that scale, `only` is exactly one, and `labels` is what fired. Flags are 1/0 and
    not True/False: the numeric operators reject a bool as "not a number", so `gte 1` on
    a real bool would never match.

    `spec` is the fingerprint of the group definitions — see `groups_signature`.
    """
    best: dict[str, float] = {}
    counts: dict[str, int] = {}
    for detection in detections:
        label = detection.label.strip()
        if not label:
            continue
        counts[label] = counts.get(label, 0) + 1
        best[label] = max(best.get(label, 0.0), detection.confidence)

    out: dict[str, object] = {"model": model, "mtime": stamp}
    for label in sorted(best):
        out[label] = round(best[label], 3)
        out[f"{label}.count"] = counts[label]
    out["classes"] = ",".join(sorted(counts))

    folded = {label.casefold(): confidence for label, confidence in best.items()}
    group_list = list(groups)
    out["spec"] = groups_signature(group_list)
    for group in group_list:
        prefix = f"group.{group.name}"
        fired = sorted(
            label for label in group.labels if folded.get(label.casefold(), 0.0) >= group.threshold
        )
        out[f"{prefix}.count"] = len(fired)
        out[f"{prefix}.any"] = 1 if fired else 0
        out[f"{prefix}.all"] = 1 if len(fired) == len(group.labels) else 0
        out[f"{prefix}.only"] = 1 if len(fired) == 1 else 0
        out[f"{prefix}.labels"] = ",".join(fired)

    return out


def groups_signature(groups: Iterable[DetectionGroup]) -> str:
    """A stable one-line fingerprint of the group definitions.

    Groups are configuration, so editing one changes what a stored block means: `count`
    for a group of two labels is a different number from `count` for a group of three.
    Without this in the block, a cached file would keep answering the question the old
    group asked, and the fix would look like "--force again".
    """
    parts: list[str] = []
    for group in sorted(groups, key=lambda item: item.name.casefold()):
        labels = ",".join(sorted(label.casefold() for label in group.labels))
        parts.append(f"{group.name.casefold()}:{group.threshold}:{labels}")
    return ";".join(parts)
