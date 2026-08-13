/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	snapshotsv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/tools/remotecommand"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/rijojohn85/snapkeep/api/v1alpha1"
	constants "github.com/rijojohn85/snapkeep/pkg"
)

// VolumeBackupReconciler contains the Kubernetes clients and configuration used
// to turn a VolumeBackup request into a CSI VolumeSnapshot.
//
// Reconciliation may run many times for the same VolumeBackup, so the controller
// records progress in status conditions and uses those conditions to avoid
// repeating hooks whose successful completion has already been saved.
type VolumeBackupReconciler struct {
	// Client reads and writes normal Kubernetes objects and their status.
	client.Client
	// Scheme teaches clients and encoders about the Kubernetes object types used
	// by this controller, including VolumeBackup, Pod, and VolumeSnapshot.
	Scheme *runtime.Scheme
	// Recoder publishes Events that users can inspect with kubectl describe.
	Recoder events.EventRecorder
	// RESTClient builds the Pod exec request used by pre- and post-hooks.
	RESTClient rest.Interface
	// RESTConfig supplies authentication and connection details to the exec
	// transport that streams a command into a Pod.
	RESTConfig *rest.Config
}

// fetchLatestVolumeBackup reads the newest copy of a VolumeBackup from the API
// server. Status updates use this helper immediately before writing so they do
// not accidentally overwrite a newer resource version held by another
// reconciliation or Kubernetes client.
func (r *VolumeBackupReconciler) fetchLatestVolumeBackup(ctx context.Context, name, ns string) (*v1alpha1.VolumeBackup, error) {
	var volumeBackup v1alpha1.VolumeBackup
	// A namespaced name is the pair Kubernetes uses to uniquely identify this
	// namespaced object.
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &volumeBackup); err != nil {
		return nil, err
	}
	return &volumeBackup, nil
}

// updateVolumeBackupStatus safely applies one status change to the latest copy
// of a VolumeBackup and sends it to the status subresource.
//
// The update callback changes only the freshly fetched in-memory object. The
// helper returns that updated object because callers may need its new status
// conditions during the remainder of the same reconciliation.
func (r *VolumeBackupReconciler) updateVolumeBackupStatus(
	ctx context.Context,
	volumeBackup *v1alpha1.VolumeBackup,
	update func(*v1alpha1.VolumeBackup),
) (*v1alpha1.VolumeBackup, error) {
	// Fetch again immediately before writing to reduce resource-version conflicts.
	latest, err := r.fetchLatestVolumeBackup(ctx, volumeBackup.Name, volumeBackup.Namespace)
	if err != nil {
		return nil, err
	}
	// Let the caller describe the exact status transition without duplicating the
	// fetch-and-update sequence throughout the controller.
	update(latest)
	// Status().Update writes only the status subresource, not the user's spec.
	if err := r.Status().Update(ctx, latest); err != nil {
		return nil, err
	}
	return latest, nil
}

// These RBAC markers are read by controller-gen. They grant the deployed
// controller permission to manage backups and snapshots, execute hook commands
// in Pods, and publish Kubernetes Events.
// +kubebuilder:rbac:groups=rijojohn.rijojohn.xyz,resources=volumebackups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rijojohn.rijojohn.xyz,resources=volumebackups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=rijojohn.rijojohn.xyz,resources=volumebackups/finalizers,verbs=update
// +kubebuilder:rbac:groups="events.k8s.io",resources=events,verbs=create;update;patch
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshots,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshotclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups="storage.k8s.io",resources=storageclasses,verbs=get;list;watch

// Reconcile advances one VolumeBackup by one or more safe steps toward a
// completed snapshot.
//
// Its main stages are:
//  1. Read the VolumeBackup and stop if it is already finished.
//  2. Run and record the pre-hook when a snapshot has not been created yet.
//  3. Create, or recover, the deterministically named VolumeSnapshot.
//  4. Read the snapshot's current status and hand it to reconcileSnapshot.
//  5. If a failure occurred after the pre-hook, run the post-hook as rollback.
//
// Returning an error asks controller-runtime to retry with backoff. Returning a
// Result with RequeueAfter asks for a normal timed check while asynchronous CSI
// snapshot work is still in progress.
func (r *VolumeBackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// Add the resource identity to every log entry produced from this logger.
	log := logf.FromContext(ctx).WithValues("volumebackup", req.Name, "namespace", req.Namespace)
	log.V(4).Info("Reconciling VolumeBackup")

	// The request contains only a name and namespace, so read the full object.
	var volumeBackup v1alpha1.VolumeBackup
	if err := r.Get(ctx, req.NamespacedName, &volumeBackup); err != nil {
		if apierrors.IsNotFound(err) {
			// Deletion between the queued request and this read is normal. There is
			// no object left to reconcile and therefore nothing to retry.
			log.Info("VolumeBackup not found, probably deleted")
			return ctrl.Result{}, nil
		}
		log.Error(err, "Unable to fetch VolumeBackup")
		return ctrl.Result{}, err
	}

	// Ready is terminal: the snapshot and post-hook both completed successfully.
	if volumeBackup.Status.Phase == constants.PHASE_READY_TO_USE {
		return ctrl.Result{}, nil
	}
	// Failed is also terminal once rollback has completed. If a previous
	// post-hook attempt failed, retry only that cleanup step.
	if volumeBackup.Status.Phase == constants.PHASE_FAILED {
		if needsRollback(&volumeBackup) {
			if _, err := r.runPostHook(ctx, &volumeBackup); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	// An empty snapshot name means this backup has not yet recorded a child
	// VolumeSnapshot. Complete the pre-hook before creating that child.
	if volumeBackup.Status.SnapshotName == "" {
		updated, err := r.runPreHook(ctx, &volumeBackup)
		if err != nil {
			return ctrl.Result{}, err
		}
		volumeBackup = *updated

		// The child name is deterministic, so this also recovers a snapshot that
		// was created before an earlier reconciliation crashed.
		snapshot, err := r.createVolumeSnapshot(ctx, volumeBackup)
		if err != nil {
			log.Error(err, "Unable to create VolumeSnapshot")
			// Save failure before rollback. A later retry will then resume cleanup
			// instead of running the pre-hook or attempting creation again.
			failed, statusErr := r.markBackupFailed(ctx, &volumeBackup, "SnapshotCreateFailed", err.Error())
			if statusErr == nil && needsRollback(failed) {
				_, statusErr = r.runPostHook(ctx, failed)
			}
			return ctrl.Result{}, errors.Join(err, statusErr)
		}

		// Persist the child name before waiting. Future reconciliations can now
		// find the same snapshot without repeating the pre-hook.
		updated, err = r.updateVolumeBackupStatus(ctx, &volumeBackup, func(latest *v1alpha1.VolumeBackup) {
			latest.Status.SnapshotName = snapshot.Name
			latest.Status.Phase = constants.PHASE_CREATING
			latest.Status.ReadyToUse = false
			setSnapshotCondition(latest, metav1.ConditionFalse, "SnapshotCreating", "VolumeSnapshot is being created")
		})
		if err != nil {
			log.Error(err, "Unable to update VolumeBackup status")
			return ctrl.Result{}, err
		}
		volumeBackup = *updated
		// A recovered existing snapshot may already be ready, so inspect it now
		// instead of always waiting for another reconciliation.
		return r.reconcileSnapshot(ctx, &volumeBackup, snapshot)
	}

	// A snapshot name in status means creation has already begun. Read the child
	// object to learn whether the CSI snapshot operation is pending, ready, or failed.
	var snapshot snapshotsv1.VolumeSnapshot
	if err := r.Get(ctx, types.NamespacedName{Name: volumeBackup.Status.SnapshotName, Namespace: volumeBackup.Namespace}, &snapshot); err != nil {
		if apierrors.IsNotFound(err) {
			// Keep the missing name in the message for diagnosis, mark the backup
			// failed, and undo a completed pre-hook if cleanup is still required.
			message := fmt.Sprintf("Snapshot %s not found", volumeBackup.Status.SnapshotName)
			log.Info("VolumeSnapshot not found", "snapshot", volumeBackup.Status.SnapshotName)
			failed, statusErr := r.markBackupFailed(ctx, &volumeBackup, "SnapshotNotFound", message)
			if statusErr == nil && needsRollback(failed) {
				_, statusErr = r.runPostHook(ctx, failed)
			}
			return ctrl.Result{}, statusErr
		}
		log.Error(err, "Unable to fetch VolumeSnapshot")
		r.Recoder.Eventf(&volumeBackup, nil, corev1.EventTypeWarning, "SnapshotFetchFailed", "Create", "Error fetching VolumeSnapshot: %v", err)
		return ctrl.Result{}, err
	}

	// Centralize the snapshot status state machine so newly created, recovered,
	// and previously recorded snapshots all follow identical rules.
	return r.reconcileSnapshot(ctx, &volumeBackup, &snapshot)
}

// reconcileSnapshot translates the external VolumeSnapshot's status into the
// VolumeBackup workflow.
//
// A reported snapshot error fails the backup and starts rollback. A snapshot
// whose readiness is missing or false is still being processed, so this method
// schedules another normal check. Once ready, it completes the post-hook before
// marking the VolumeBackup ready. Keeping post-hook completion separate from
// final readiness means a failed status write can be retried without executing
// an already recorded post-hook again.
func (r *VolumeBackupReconciler) reconcileSnapshot(
	ctx context.Context,
	volumeBackup *v1alpha1.VolumeBackup,
	snapshot *snapshotsv1.VolumeSnapshot,
) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	// The snapshot controller reports asynchronous CSI failures in Status.Error,
	// not as an error from the original Create API call.

	if snapshot == nil || snapshot.Status == nil {
		log.Info("napshot status is nil, waiting for CSI to populate it")
		return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
	}

	if snapshot.Status.Error != nil {
		message := "VolumeSnapshot creation failed"
		if snapshot.Status.Error.Message != nil {
			message = *snapshot.Status.Error.Message
		}
		// Record failure first so any retry enters the rollback-only path.
		failed, err := r.markBackupFailed(ctx, volumeBackup, "SnapshotFailed", message)
		if err == nil && needsRollback(failed) {
			_, err = r.runPostHook(ctx, failed)
		}
		return ctrl.Result{}, err
	}

	// Nil means the snapshot controller has not reported readiness yet. False
	// means it has reported that the snapshot is not ready. Both are normal
	// waiting states rather than controller errors.
	if snapshot.Status.ReadyToUse == nil || !*snapshot.Status.ReadyToUse {
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// The post-hook must finish before users are told the backup is ready. It may
	// resume writes that the pre-hook paused.
	updated, err := r.runPostHook(ctx, volumeBackup)
	if err != nil {
		return ctrl.Result{}, err
	}
	// This is the final successful state transition for the backup.
	updated, err = r.updateVolumeBackupStatus(ctx, updated, func(latest *v1alpha1.VolumeBackup) {
		latest.Status.Phase = constants.PHASE_READY_TO_USE
		latest.Status.ReadyToUse = true
		setSnapshotCondition(latest, metav1.ConditionTrue, "SnapshotCreated", "VolumeSnapshot is ready to use")
	})
	if err != nil {
		log.Error(err, "Unable to update VolumeBackup status")
		return ctrl.Result{}, err
	}
	r.Recoder.Eventf(updated, snapshot, corev1.EventTypeNormal, "SnapshotCreationSuccess", "Create", "VolumeSnapshot is ready to use")
	return ctrl.Result{}, nil
}

// markBackupFailed records a terminal snapshot failure on the latest
// VolumeBackup. It does not run cleanup itself; the caller performs the
// post-hook after failure has been saved so a retry knows it should only resume
// rollback. The reason is a stable machine-readable value, while message gives
// users the human-readable details.
func (r *VolumeBackupReconciler) markBackupFailed(
	ctx context.Context,
	volumeBackup *v1alpha1.VolumeBackup,
	reason string,
	message string,
) (*v1alpha1.VolumeBackup, error) {
	return r.updateVolumeBackupStatus(ctx, volumeBackup, func(latest *v1alpha1.VolumeBackup) {
		latest.Status.Phase = constants.PHASE_FAILED
		latest.Status.ReadyToUse = false
		setSnapshotCondition(latest, metav1.ConditionFalse, reason, message)
	})
}

// setSnapshotCondition creates or replaces the single condition describing
// snapshot creation. meta.SetStatusCondition preserves the condition list's
// one-entry-per-type rule and automatically manages LastTransitionTime when the
// condition changes. ObservedGeneration says which version of spec was examined.
func setSnapshotCondition(volumeBackup *v1alpha1.VolumeBackup, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&volumeBackup.Status.Conditions, metav1.Condition{
		Type:               constants.CONDITION_SNAPSHOT_CREATED,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: volumeBackup.Generation,
	})
}

// needsRollback reports whether a successful pre-hook still needs its matching
// post-hook. Rollback is possible only when both hooks were configured, the
// pre-hook success was persisted, and post-hook success was not yet persisted.
// This check lets failed reconciliations retry cleanup without recreating a
// snapshot or rerunning the pre-hook.
func needsRollback(volumeBackup *v1alpha1.VolumeBackup) bool {
	return volumeBackup.Spec.PreHook != nil &&
		volumeBackup.Spec.PostHook != nil &&
		meta.IsStatusConditionTrue(volumeBackup.Status.Conditions, constants.CONDITION_PRE_HOOK_DONE) &&
		!meta.IsStatusConditionTrue(volumeBackup.Status.Conditions, constants.CONDITION_POST_HOOK_DONE)
}

// runPreHook executes the optional command that prepares an application for a
// consistent snapshot, such as pausing database writes.
//
// If no hook is configured, or a previous success is already recorded, it does
// nothing. Otherwise it executes the command inside the configured Pod and
// stores a PreHookCompleted condition. Both success and failure are visible in
// status; failures are also returned so controller-runtime retries them.
//
// There is necessarily a small crash window between the remote command finishing
// and its condition being stored. For that reason hook commands should still be
// safe to execute more than once.
func (r *VolumeBackupReconciler) runPreHook(ctx context.Context, volumeBackup *v1alpha1.VolumeBackup) (*v1alpha1.VolumeBackup, error) {
	// A true completion condition is durable evidence that this hook should not
	// be executed again during the current backup workflow.
	if volumeBackup.Spec.PreHook == nil || meta.IsStatusConditionTrue(volumeBackup.Status.Conditions, constants.CONDITION_PRE_HOOK_DONE) {
		return volumeBackup, nil
	}

	log := logf.FromContext(ctx)
	// Keep stdout and stderr for logs and Events because they are often the most
	// useful information when an application-specific command fails.
	output, stderr, hookErr := r.runHook(ctx, volumeBackup.Namespace, *volumeBackup.Spec.PreHook)
	status := metav1.ConditionTrue
	reason := "PreHookSucceeded"
	message := "Pre-hook completed successfully"
	if hookErr != nil {
		status = metav1.ConditionFalse
		reason = "PreHookFailed"
		message = fmt.Sprintf("Pre-hook failed: %v", hookErr)
		log.Error(hookErr, "Unable to run pre-hook", "stderr", stderr, "output", output)
	}

	// Persist the result before moving on to snapshot creation.
	updated, statusErr := r.updateVolumeBackupStatus(ctx, volumeBackup, func(latest *v1alpha1.VolumeBackup) {
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               constants.CONDITION_PRE_HOOK_DONE,
			Status:             status,
			Reason:             reason,
			Message:            message,
			ObservedGeneration: latest.Generation,
		})
	})
	if statusErr != nil {
		return volumeBackup, errors.Join(hookErr, statusErr)
	}
	if hookErr != nil {
		r.Recoder.Eventf(updated, nil, corev1.EventTypeWarning, "PreHookFailed", "Create", "Pre-hook failed: %v, stderr: %s", hookErr, stderr)
		return updated, hookErr
	}
	log.Info("Pre-hook executed successfully", "output", output)
	r.Recoder.Eventf(updated, nil, corev1.EventTypeNormal, "PreHookSuccess", "Create", "Pre-hook executed successfully, output: %s", output)
	return updated, nil
}

// runPostHook executes the optional command that returns the application to its
// normal state, such as resuming database writes.
//
// It is used on both successful snapshot completion and failure rollback. A
// recorded PostHookCompleted condition makes later reconciliations skip an
// already completed command. A failed post-hook remains incomplete and returns
// an error, allowing the controller to retry cleanup.
//
// As with the pre-hook, a process crash can happen after command execution but
// before status persistence, so the command should be safe to repeat.
func (r *VolumeBackupReconciler) runPostHook(ctx context.Context, volumeBackup *v1alpha1.VolumeBackup) (*v1alpha1.VolumeBackup, error) {
	// Skip absent hooks and hooks whose success was saved previously.
	if volumeBackup.Spec.PostHook == nil || meta.IsStatusConditionTrue(volumeBackup.Status.Conditions, constants.CONDITION_POST_HOOK_DONE) {
		return volumeBackup, nil
	}

	log := logf.FromContext(ctx)
	// Capture command output for diagnostics without sending it to the manager's
	// own standard streams.
	output, stderr, hookErr := r.runHook(ctx, volumeBackup.Namespace, *volumeBackup.Spec.PostHook)
	status := metav1.ConditionTrue
	reason := "PostHookSucceeded"
	message := "Post-hook completed successfully"
	if hookErr != nil {
		status = metav1.ConditionFalse
		reason = "PostHookFailed"
		message = fmt.Sprintf("Post-hook failed: %v", hookErr)
		log.Error(hookErr, "Unable to run post-hook", "stderr", stderr, "output", output)
	}

	// Persist the result independently from final backup readiness. If the later
	// readiness update conflicts, this condition prevents another hook execution.
	updated, statusErr := r.updateVolumeBackupStatus(ctx, volumeBackup, func(latest *v1alpha1.VolumeBackup) {
		meta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               constants.CONDITION_POST_HOOK_DONE,
			Status:             status,
			Reason:             reason,
			Message:            message,
			ObservedGeneration: latest.Generation,
		})
	})
	if statusErr != nil {
		return volumeBackup, errors.Join(hookErr, statusErr)
	}
	if hookErr != nil {
		r.Recoder.Eventf(updated, nil, corev1.EventTypeWarning, "PostHookFailed", "Create", "Post-hook failed: %v, stderr: %s", hookErr, stderr)
		return updated, hookErr
	}
	log.Info("Post-hook executed successfully", "output", output)
	r.Recoder.Eventf(updated, nil, corev1.EventTypeNormal, "PostHookSuccess", "Create", "Post-hook executed successfully, output: %s", output)
	return updated, nil
}

// runHook executes one HookSpec inside an existing Pod container using the same
// Kubernetes exec mechanism as "kubectl exec".
//
// It builds a pods/exec REST request, creates an SPDY streaming connection, and
// waits for the remote command to finish. Standard output and standard error are
// captured separately and returned to the caller for logs, Events, and status
// decisions. A non-zero remote exit or connection problem is returned as an
// error. This function does not update VolumeBackup status by itself.
func (r *VolumeBackupReconciler) runHook(ctx context.Context, namespace string, hook v1alpha1.HookSpec) (string, string, error) {
	// This request identifies the exact Pod, namespace, and exec subresource.
	req := r.RESTClient.Post().
		Resource("pods").
		Name(hook.PodName).
		Namespace(namespace).
		SubResource("exec")
	// PodExecOptions describes which container and command Kubernetes should run.
	// No terminal or stdin is needed because controller hooks are non-interactive.
	option := &corev1.PodExecOptions{
		Container: hook.ContainerName,
		Command:   hook.Command,
		Stdin:     false,
		Stdout:    true,
		Stderr:    true,
		TTY:       false,
	}
	// Encode PodExecOptions as query parameters understood by the API server.
	req.VersionedParams(option, runtime.NewParameterCodec(r.Scheme))

	// SPDY provides the multiplexed streams used by the Kubernetes exec API.
	exec, err := remotecommand.NewSPDYExecutor(r.RESTConfig, "POST", req.URL())
	if err != nil {
		return "", "", err
	}
	// Store remote output in memory so the caller can decide how to report it.
	var stdout, stderr bytes.Buffer
	err = exec.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdout: &stdout,
		Stderr: &stderr,
		Tty:    false,
	})
	if err != nil {
		return "", "", err
	}

	return stdout.String(), stderr.String(), err
}

// createVolumeSnapshot ensures that the deterministic child VolumeSnapshot
// exists and returns it.
//
// Normal creation returns the new in-memory object. If an object with the same
// name already exists, the method fetches and returns that object instead of
// treating it as failure. This makes retries safe when a previous reconciliation
// created the snapshot but crashed before saving its name in VolumeBackup status.
func (r *VolumeBackupReconciler) createVolumeSnapshot(ctx context.Context, volumeBackup v1alpha1.VolumeBackup) (*snapshotsv1.VolumeSnapshot, error) {
	// Construct the desired child without sending it to Kubernetes yet.
	snapshot, err := r.createVolumeSnapshotObject(&volumeBackup)
	if err != nil {
		return nil, err
	}
	// Create is idempotent here because the child has a stable name derived from
	// its owning VolumeBackup.
	if err := r.Create(ctx, snapshot); err != nil {
		if apierrors.IsAlreadyExists(err) {
			// Recover the object created by an earlier attempt and let the normal
			// readiness path inspect its current status.
			var existing snapshotsv1.VolumeSnapshot
			if err := r.Get(ctx, types.NamespacedName{Name: generateVolumeSnapshotName(volumeBackup), Namespace: volumeBackup.Namespace}, &existing); err != nil {
				return nil, fmt.Errorf("error fetching already created snapshot %w", err)
			}
			return &existing, nil
		}
		return nil, err
	}
	return snapshot, nil
}

// generateVolumeSnapshotName returns the stable name used for a backup's child
// snapshot. A stable name prevents retries from producing multiple snapshots
// for the same VolumeBackup.
func generateVolumeSnapshotName(volBackup v1alpha1.VolumeBackup) string {
	return fmt.Sprintf("snapshot-%s", volBackup.Name)
}

// createVolumeSnapshotObject builds the desired VolumeSnapshot in memory.
//
// The snapshot uses the PVC and VolumeSnapshotClass selected in VolumeBackup
// spec. SetControllerReference records that the VolumeBackup owns this child,
// allowing Kubernetes garbage collection to remove the snapshot when its owner
// is deleted. The method returns an error when the owner reference cannot be
// encoded with the controller's scheme.
func (r *VolumeBackupReconciler) createVolumeSnapshotObject(volBackup *v1alpha1.VolumeBackup) (*snapshotsv1.VolumeSnapshot, error) {
	// Point the CSI VolumeSnapshot at the source PVC in the same namespace.
	snapshot := snapshotsv1.VolumeSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:      generateVolumeSnapshotName(*volBackup),
			Namespace: volBackup.Namespace,
		},
		Spec: snapshotsv1.VolumeSnapshotSpec{
			Source: snapshotsv1.VolumeSnapshotSource{
				PersistentVolumeClaimName: &volBackup.Spec.PVCName,
			},
			VolumeSnapshotClassName: &volBackup.Spec.VolumeSnapshotClassName,
		},
	}
	// Make VolumeBackup the controlling owner of the generated snapshot.
	if err := controllerutil.SetControllerReference(volBackup, &snapshot, r.Scheme); err != nil {
		return nil, err
	}
	return &snapshot, nil
}

// SetupWithManager registers the VolumeBackup reconciler with controller-runtime.
// The manager starts a worker whenever a VolumeBackup is created or changed and
// sends its namespaced name to Reconcile. Snapshot progress is intentionally
// observed through the timed requeues returned by Reconcile rather than through
// a direct VolumeSnapshot watch in this learning controller.
func (r *VolumeBackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.VolumeBackup{}).
		Named("volumebackup").
		Complete(r)
}
