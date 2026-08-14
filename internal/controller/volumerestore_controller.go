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
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	snapshotsv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/rijojohn85/snapkeep/api/v1alpha1"
	constants "github.com/rijojohn85/snapkeep/pkg"
	corev1 "k8s.io/api/core/v1"
)

// VolumeRestoreReconciler reconciles a VolumeRestore object
type VolumeRestoreReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

func (r *VolumeRestoreReconciler) fetchVolumeSnapshot(ctx context.Context, volumeResotre *v1alpha1.VolumeRestore) (*snapshotsv1.VolumeSnapshot, error) {
	var volumeSnapshot snapshotsv1.VolumeSnapshot
	if err := r.Get(ctx, types.NamespacedName{Namespace: volumeResotre.Namespace, Name: volumeResotre.Spec.SnapshotName}, &volumeSnapshot); err != nil {
		return nil, err
	}
	return &volumeSnapshot, nil
}

// +kubebuilder:rbac:groups=rijojohn.rijojohn.xyz,resources=volumerestores,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rijojohn.rijojohn.xyz,resources=volumerestores/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=rijojohn.rijojohn.xyz,resources=volumerestores/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshots,verbs=get;list;watch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the VolumeRestore object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.24.1/pkg/reconcile
func (r *VolumeRestoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx).WithValues("VolumeRestore", req.NamespacedName)
	log.V(4).Info("Reconciling VolumeRestore", "request", req)

	// 1. Fetch VolumeRestore. Not found -> return nil.
	var volumeRestore v1alpha1.VolumeRestore
	if err := r.Get(ctx, req.NamespacedName, &volumeRestore); err != nil {
		if client.IgnoreNotFound(err) != nil {
			log.Error(err, "unable to fetch VolumeRestore")
			return ctrl.Result{}, err
		}
		log.Info("VolumeRestore not found, probably deleted")
		return ctrl.Result{}, nil
	}
	// 2. Terminal check: if "restore complete" condition already True -> return nil.
	failCond := meta.IsStatusConditionTrue(volumeRestore.Status.Conditions, constants.CONDITION_SNAPSHOT_RESTORE_FAILED)
	successCond := meta.IsStatusConditionTrue(volumeRestore.Status.Conditions, constants.CONDITION_SNAPSHOT_RESTORED)
	if failCond || successCond {
		log.Info("VolumeRestore already in terminal state, skipping reconciliation")
		return ctrl.Result{}, nil
	}

	// 3. Fetch source VolumeSnapshot (spec.snapshotName). Not found or readyToUse != true -> RequeueAfter.
	volumeSnapshot, err := r.fetchVolumeSnapshot(ctx, &volumeRestore)
	if apierrors.IsNotFound(err) {
		log.Error(err, "VolumeSnapshot not found")
		return ctrl.Result{}, err
	} else if err != nil {
		log.Error(err, "Error fetching volumeSnapshot", "volumesnapshot", volumeRestore.Spec.SnapshotName)
		return ctrl.Result{}, err
	}
	if volumeSnapshot == nil {
		err := fmt.Errorf("VolumeSnapshot not ready: %s", volumeRestore.Spec.SnapshotName)
		log.Error(err, err.Error())
		return ctrl.Result{}, err
	} else if volumeSnapshot.Status != nil && volumeSnapshot.Status.ReadyToUse != nil && !*volumeSnapshot.Status.ReadyToUse {
		log.Info("VolumeSnapshot not ready to use", "volumesnapshot", volumeRestore.Spec.SnapshotName)
		return ctrl.Result{RequeueAfter: constants.REQUEUE_AFTER}, nil
	}

	// 4. Resolve storage size: spec.Storage if set, else snapshot.Status.RestoreSize.
	volRestoreSize, err := resolveVolumeSize(&volumeRestore, volumeSnapshot)
	if err != nil {
		log.Error(err, "could not determine restore size")
		latest, err := r.fetchLatestVolumeRestore(ctx, req.NamespacedName)
		if err != nil {
			log.Error(err, "failed to fetch latest VolumeRestore")
			return ctrl.Result{}, err
		}
		// Update status with failure reason
		// TODO: check nil dereference
		meta.SetStatusCondition(&latest.Status.Conditions, createStatusCondition(
			constants.CONDITION_SNAPSHOT_RESTORE_FAILED,
			metav1.ConditionTrue,
			"SizeResolutionFailed",
			fmt.Sprintf("Could not determine volume size: %v", err),
			latest.Generation,
		))
		if err := r.updateVolumeRestoreStatus(ctx, latest); err != nil {
			log.Error(err, "unable to update VolumeRestore status")
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}
	// 5. Build PVC in memory: name, storageClassName, accessModes, resolved size, dataSource{kind, apiGroup hardcoded}.
	pvc := createPVCObject(volumeRestore.Name, volumeRestore.Namespace, &volumeRestore.Spec, volRestoreSize)
	// 6. SetControllerReference (VolumeRestore owns PVC).
	if err := controllerutil.SetControllerReference(&volumeRestore, &pvc, r.Scheme); err != nil {
		log.Error(err, "Error setting controller reference")
		return ctrl.Result{}, err
	}
	// 7. Create PVC idempotently: on AlreadyExists, fetch and reuse existing instead of failing.
	err = r.createPVC(ctx, pvc)
	if err != nil {
		log.Error(err, "Error creating pvc", "pvc", pvc.Name)
		return ctrl.Result{}, err
	}
	// fetch
	latestPVC, err := r.fetchLatestPVC(ctx, types.NamespacedName{Namespace: pvc.Namespace, Name: pvc.Name})
	if err != nil {
		log.Error(err, "Error fetching latest pvc")
		return ctrl.Result{}, err
	}

	// 8. Fetch latest VR
	latestVR, err := r.fetchLatestVolumeRestore(ctx, req.NamespacedName)
	if err != nil {
		log.Error(err, "Error fetching latest volume restore")
		return ctrl.Result{}, err
	}

	// 9. Check PVC phase: Bound -> set terminal condition True, done. Pending -> RequeueAfter. Lost -> decide if handled.
	switch latestPVC.Status.Phase {
	case corev1.ClaimBound:
		// PVC is bound, set terminal condition True
		latestVR.Status.PVCName = latestPVC.Name
		meta.SetStatusCondition(&latestVR.Status.Conditions, createStatusCondition(
			constants.CONDITION_SNAPSHOT_RESTORED,
			metav1.ConditionTrue,
			"RestoreCompleted",
			fmt.Sprintf("PVC %s is bound and ready", latestPVC.Name),
			latestVR.Generation,
		))
		if err := r.updateVolumeRestoreStatus(ctx, latestVR); err != nil {
			log.Error(err, "unable to update VolumeRestore status")
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	case corev1.ClaimPending:
		log.Info("PVC is still pending", "pvc", latestPVC.Name)
		return ctrl.Result{RequeueAfter: constants.REQUEUE_AFTER}, nil
	case corev1.ClaimLost:
		log.Error(fmt.Errorf("PVC lost"), "PVC volume is lost, cannot continue with restore", "pvc", latestPVC.Name)
		meta.SetStatusCondition(&latestVR.Status.Conditions, createStatusCondition(
			constants.CONDITION_SNAPSHOT_RESTORE_FAILED,
			metav1.ConditionTrue,
			"PVCLost",
			fmt.Sprintf("PVC %s lost its volume", latestPVC.Name),
			latestVR.Generation,
		))
		if err := r.updateVolumeRestoreStatus(ctx, latestVR); err != nil {
			log.Error(err, "unable to update VolumeRestore status")
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, nil
	}

	return ctrl.Result{}, nil
}

// fetchLatestPVC fetches the latest pvc
func (r *VolumeRestoreReconciler) fetchLatestPVC(ctx context.Context, namespacedName types.NamespacedName) (*corev1.PersistentVolumeClaim, error) {
	var pvc corev1.PersistentVolumeClaim
	if err := r.Get(ctx, namespacedName, &pvc); err != nil {
		return nil, err
	}
	return &pvc, nil
}

func (r *VolumeRestoreReconciler) fetchLatestVolumeRestore(ctx context.Context, namespacedName types.NamespacedName) (*v1alpha1.VolumeRestore, error) {
	var volumeRestore v1alpha1.VolumeRestore
	if err := r.Get(ctx, namespacedName, &volumeRestore); err != nil {
		return nil, err
	}
	return &volumeRestore, nil
}

// createPVC created the PVC in the cluster
func (r *VolumeRestoreReconciler) createPVC(ctx context.Context, pvc corev1.PersistentVolumeClaim) error {
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, &pvc, func() error { return nil })
	if err != nil {
		return err
	}
	return nil
}

func createPVCObject(name, ns string, volumeRestoreSpec *v1alpha1.VolumeRestoreSpec, volRestoreSize *resource.Quantity) corev1.PersistentVolumeClaim {
	apiGroup := "snapshot.storage.k8s.io"
	pvcSpec := corev1.PersistentVolumeClaimSpec{
		AccessModes: volumeRestoreSpec.AccessModes,
		Resources: corev1.VolumeResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceStorage: *volRestoreSize,
			},
		},
		StorageClassName: volumeRestoreSpec.StorageClassName,
		DataSource: &corev1.TypedLocalObjectReference{
			APIGroup: &apiGroup,
			Kind:     "VolumeSnapshot",
			Name:     volumeRestoreSpec.SnapshotName,
		},
	}
	return corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
		},
		Spec: pvcSpec,
	}
}

func createStatusCondition(conditionType string, conditionStatus metav1.ConditionStatus, reason, message string, observedGeneration int64) metav1.Condition {
	return metav1.Condition{
		Type:               conditionType,
		Status:             conditionStatus,
		ObservedGeneration: observedGeneration,
		Reason:             reason,
		Message:            message,
	}
}

func (r *VolumeRestoreReconciler) updateVolumeRestoreStatus(ctx context.Context, volumeRestore *v1alpha1.VolumeRestore) error {
	return r.Status().Update(ctx, volumeRestore)
}

// SetupWithManager sets up the controller with the Manager.
func (r *VolumeRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.VolumeRestore{}).
		Named("volumerestore").
		Complete(r)
}

// resolveVolumeSize resolves the volume size for a VolumeRestore.
//
// If Spec.Storage is set, it is used as long as it's not smaller than the
// snapshot's restore size — otherwise the restore size is used instead.
// If Spec.Storage is unset, the snapshot's restore size is used.
// If neither is set, an error is returned.
func resolveVolumeSize(volumeRestore *v1alpha1.VolumeRestore, volumeSnapshot *snapshotsv1.VolumeSnapshot) (*resource.Quantity, error) {
	requested := volumeRestore.Spec.Storage
	snapshotSize := volumeSnapshot.Status.RestoreSize

	switch {
	case requested == nil && snapshotSize == nil:
		return nil, fmt.Errorf("neither VolumeRestore.Spec.Storage nor VolumeSnapshot.Status.RestoreSize is set")
	case requested == nil:
		return snapshotSize, nil
	case snapshotSize == nil:
		return requested, nil
	case requested.Cmp(*snapshotSize) < 0:
		return snapshotSize, nil
	default:
		return requested, nil
	}
}
