# More Operations

## Using TTL(Time To Live)

NusDB supports TTL(Time to Live) for keys, you can use `tx.Put` function with a `ttl` parameter.

```go
if err := db.Update(
    func(tx *nutsdb.Tx) error {
    key := []byte("name1")
    val := []byte("val1")
    bucket := "bucket1"
    
    // If set ttl = 0 or Persistent, this key will never expired.
    // Set ttl = 60 , after 60 seconds, this key will expired.
    if err := tx.Put(bucket, key, val, 60); err != nil {
        return err
    }
    return nil
}); err != nil {
    log.Fatal(err)
}
```

## Merge Operation

In order to maintain high-performance writing, NutsDB will write multiple copies of the same key. If your service has multiple updates or deletions to the same key, and you want to merge the same key, you can use NutsDB to provide `db.Merge()`method. This method requires you to write a merge strategy according to the actual situation. Once executed, it will block normal write requests, so it is best to avoid peak periods, such as scheduled execution in the middle of the night.

Of course, if you don't have too many updates or deletes for the same key, it is recommended not to use the Merge() function.

```go
err := db.Merge()
if err != nil {
    ...
}
```

Notice: the `HintBPTSparseIdxMode` mode does not support the merge operation of the current version.

## Budgeted, cancellable and resumable merge tasks

`db.Merge()` runs a whole compaction synchronously. For large datasets that can
take a long time, cannot be interrupted without losing the work already done,
and does not report how far along it is. The merge task API addresses all three
points while keeping the same correctness guarantees:

- **Budgeted**: bound a single run with a `TimeBudget`. When the budget is
  exhausted the task stops at a durable segment boundary.
- **Cancellable**: canceling the task's `context.Context` pauses it at the next
  segment boundary. Nothing already written is discarded. Database shutdown
  aborts the run instead and removes partial outputs, leaving the original
  data files untouched.
- **Resumable**: a paused task is persisted in a task manifest plus merge
  output files. `ResumeMergeTask` reopens those outputs and continues from the
  first unprocessed segment, so entries are never rewritten twice and progress
  counters never double-count.
- **Streaming and bounded in memory**: rewritten entries go straight to the
  output files; no per-entry state is retained, so extra memory stays flat as
  the dataset grows.
- **Observable**: `MergeProgress` reports processed segments/bytes, scanned,
  written and skipped entry counts, and the current task state.

A checkpoint is always taken at a source-segment boundary, which keeps every
paused state internally consistent.

```go
cfg := nutsdb.MergeTaskConfig{
    TimeBudget:       30 * time.Second,
    ProgressInterval: time.Second,
    ProgressFunc: func(p nutsdb.MergeProgress) {
        log.Printf("merge %.0f%% done (%d/%d segments)",
            p.Fraction()*100, p.DoneSegments, p.TotalSegments)
    },
}

ctx, cancel := context.WithCancel(context.Background())
defer cancel()

task, err := db.StartMergeTask(ctx, cfg)
if err != nil {
    // ErrIsMerging: another merge is already running.
    return err
}

if err := task.Wait(); errors.Is(err, nutsdb.ErrMergeTaskPaused) {
    // Budget exhausted or context canceled. Resume later, possibly across
    // process restarts; the paused state lives on disk.
    resumed, err := db.ResumeMergeTask(context.Background(), cfg)
    if err != nil {
        return err
    }
    if err := resumed.Wait(); err != nil {
        return err
    }
} else if err != nil {
    return err
}
```

`db.HasPausedMergeTask()` reports whether a paused task is waiting to be
resumed. The merge task uses the same negative-FileID merge output format and
hint files as Merge V2, so reads of older snapshots keep working unchanged.

## Database backup

NutsDB is easy to backup. You can use the `db.Backup()` function at given dir, call this function from a read-only transaction, and it will perform a hot backup and not block your other database reads and writes.

```go
err = db.Backup(dir)
if err != nil {
   ...
}
```



NutsDB also provides gzip to compress backups. You can use the `db.BackupTarGZ()` function.

```go
f, _ := os.Create(path)
defer f.Close()
err = db.BackupTarGZ(f)
if err != nil {
   ...
}
    
```

## Using in memory mode

In-memory mode is supported since nutsdb 0.7.0.

Run memory mode, after restarting the service, the data will be lost.

```go
opts := inmemory.DefaultOptions
db, err := inmemory.Open(opts)
if err != nil {
    ...
}

bucket := "bucket1"
key := []byte("key1")
val := []byte("val1")
err = db.Put(bucket, key, val, 0)
if err != nil {
    ...
}

entry, err := db.Get(bucket, key)
if err != nil {
    ...
}

fmt.Println("entry.Key", string(entry.Key))     // entry.Key key1
fmt.Println("entry.Value", string(entry.Value)) // entry.Value val1

```

In memory mode, there are some non-memory mode APIs that have not yet been implemented. If you need, you can submit an issue and explain your request.