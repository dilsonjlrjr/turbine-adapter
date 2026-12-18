# Changelog

## Unreleased (feature/clear-queue-by-executor)

### Changed
- `providers/postgres`: `ClearQueueAssignment(ctx, workflowID, executorID)` implements the new
  `turbine.SystemDatabase` contract. Under the row lock it only re-enqueues a workflow that is
  `PENDING` and still owned by `executorID`, so concurrent recoverers (or a restarted pod with the
  same executor ID) cannot make two workers run the same workflow. The original `queue_name` is
  kept and that queue's channel is notified (the internal queue is used only when `queue_name` is
  empty), so a recovered workflow is only claimed by runtimes that serve its queue.
- Requires the Turbine fork branch `feature/export-recovery` (the `go.mod` pseudo-version must be
  bumped to the commit that carries it before merging).
