# run-checkpoints

Stop a pipeline in the middle of its input, start it again, and get every
row exactly once. The checkpoints make this work.

```sh
go run ./examples/run-checkpoints              # from the repo root
go run .                                       # from this folder
go run ./examples/run-checkpoints -keep        # keep that folder and say where it is
go run ./examples/run-checkpoints -dir ./demo  # choose the folder (new or empty)
```

## What it does

Six files arrive, with one order each. The source reads one file per epoch
(`stream.MaxFilesPerEpoch(1)`), so the input takes six epochs.

1. **Run 1** is stopped just after epoch 4 is planned, before it is
   committed, as a crash or a Ctrl-C would stop it. The checkpoint says:

   ```
   Checkpoint: last committed epoch 3
               epoch 4 was planned but not committed: the next run runs it again
   ```

   The table has the first three orders.
2. **Run 2** is a new engine with the same checkpoints. It runs epoch 4
   again, with the same file it had planned, then epochs 5 and 6:

   ```
   recovered: epoch 4 was planned but not committed: replaying it
   epoch 4 committed: orders +1
   ```

   The table has each of the six orders once: none is lost, and none is
   written twice.

## What it shows

- An epoch is planned (the engine writes down which input it will read),
  run, then committed. The checkpoints keep both, so a stopped run can
  continue exactly where it was.
- `engine.ReadCheckpoint` reads a pipeline's checkpoint without running it.
- `engine.OnEvent` sees every event of the engine; here it prints the
  epochs and stops run 1 by cancelling its context.
