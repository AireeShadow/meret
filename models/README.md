# Model weights

Checkpoints for the AI tagger go here. Nothing in this directory is committed except this
file: a `.pt` is a download or a trained artefact, and git is the wrong place for either.
The folder exists in a fresh clone because git keeps a directory only while something in
it is tracked — and a README that explains the folder is more useful than an empty
`.gitkeep` that explains nothing.

## What goes here

meret does not read this folder by name. `[detector] model` in a rules file is a path, and
this is the obvious place to keep it:

    [detector]
    backend = "yolo"
    model = "models/face.pt"
    confidence = 0.3
    imgsz = 640

Formats are whatever the backend accepts: `.pt` for a trained Ultralytics checkpoint,
`.onnx` or `.engine` for an exported one. A bare name such as `yolo26n.pt` is not a path —
Ultralytics resolves it against its own download cache, which is why the shipped policy
uses one and a model of your own should not.

## Naming

A detector's `name` defaults to the file's stem, and that name is stored in every file's
detection block: it is how a re-run knows whether the boxes on disk came from the
checkpoint that is configured now. Renaming a file therefore invalidates the library's
whole cache — correct, but not free.

## Licensing

Weights carry their own license, and it is not meret's. Ultralytics checkpoints are
AGPL-3.0; a model trained on your own data is yours to license. Committing one into a
GPL-3.0 project is a decision, not an accident — which is the other reason this folder
ships empty.
