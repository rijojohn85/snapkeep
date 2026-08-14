package constants

import "time"

// Reconciliation phases summarize the overall VolumeBackup workflow, while
// condition names record the completion of individual snapshot and hook steps.
// The hook conditions let retries resume without repeating work whose success
// has already been stored in the Kubernetes API.
const (
	// PHASE_CREATING means the controller is waiting for the CSI snapshot
	// operation to finish.
	PHASE_CREATING = "creating"
	// PHASE_FAILED means snapshot creation cannot continue. The controller may
	// still retry the post-hook when application rollback is incomplete.
	PHASE_FAILED = "failed"
	// CONDITION_SNAPSHOT_CREATED is the condition type that reports whether the
	// child VolumeSnapshot was created successfully.
	CONDITION_SNAPSHOT_CREATED = "SNAPSHOT_CREATED"
	// CONDITION_PRE_HOOK_DONE records the latest pre-hook result and prevents a
	// successfully recorded command from running again during retries.
	CONDITION_PRE_HOOK_DONE = "PreHookCompleted"
	// CONDITION_POST_HOOK_DONE performs the same role for normal completion and
	// failure rollback through the post-hook.
	CONDITION_POST_HOOK_DONE = "PostHookCompleted"
	// PHASE_READY_TO_USE means the snapshot and optional post-hook are complete.
	PHASE_READY_TO_USE = "SNAPSHOT_CREATED"

	// records whether the snapshot has been restored to a pvc
	CONDITION_SNAPSHOT_RESTORED = "SNAPSHOT_RESTORED"

	// records whether the snapshot restore has failed
	CONDITION_SNAPSHOT_RESTORE_FAILED = "SNAPSHOT_RESTORE_FAILED"

	REQUEUE_AFTER = 30 * time.Second
)
