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

package v1alpha1

import (
	"context"
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	snapshotsv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"github.com/rijojohn85/snapkeep/api/v1alpha1"
	storagev1 "k8s.io/api/storage/v1"
)

// nolint:unused
// log is for logging in this package.
var volumerestorelog = logf.Log.WithName("volumerestore-resource")

// SetupVolumeRestoreWebhookWithManager registers the webhook for VolumeRestore in the manager.
func SetupVolumeRestoreWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &v1alpha1.VolumeRestore{}).
		WithValidator(&VolumeRestoreCustomValidator{mgr.GetClient()}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-rijojohn-rijojohn-xyz-v1alpha1-volumerestore,mutating=false,failurePolicy=fail,sideEffects=None,groups=rijojohn.rijojohn.xyz,resources=volumerestores,verbs=create;update,versions=v1alpha1,name=vvolumerestore-v1alpha1.kb.io,admissionReviewVersions=v1
// +kubebuilder:rbac:groups="storage.k8s.io",resources=storageclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups="snapshot.storage.k8s.io",resources=volumesnapshotclasses,verbs=get;list;watch

// VolumeRestoreCustomValidator struct is responsible for validating the VolumeRestore resource
// when it is created, updated, or deleted.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as this struct is used only for temporary operations and does not need to be deeply copied.
type VolumeRestoreCustomValidator struct {
	// TODO(user): Add more fields as needed for validation
	client.Client
}

// fetchVolumeSnapshot fetches the volumesnapshot with the given name and namespace.
func (v *VolumeRestoreCustomValidator) fetchVolumeSnapshot(ctx context.Context, name, namespace string) (*snapshotsv1.VolumeSnapshot, error) {
	snapshot := &snapshotsv1.VolumeSnapshot{}
	err := v.Get(ctx, client.ObjectKey{Name: name, Namespace: namespace}, snapshot)
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// fetch cluster default storage class
func (v *VolumeRestoreCustomValidator) fetchDefaultClusterSC(ctx context.Context) (string, error) {
	var scList storagev1.StorageClassList
	if err := v.List(ctx, &scList); err != nil {
		return "", err
	}
	for _, sc := range scList.Items {
		if sc.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" {
			return sc.Name, nil
		}
	}
	return "", nil
}

// fetch cluster default VolumeSnapshotClass
func (v *VolumeRestoreCustomValidator) fetchDefaultVolumeSnapshotClass(ctx context.Context) (*snapshotsv1.VolumeSnapshotClass, error) {
	var vscList snapshotsv1.VolumeSnapshotClassList
	if err := v.List(ctx, &vscList); err != nil {
		return nil, err
	}
	for _, vsc := range vscList.Items {
		if vsc.Annotations["snapshot.storage.kubernetes.io/is-default-class"] == "true" {
			return &vsc, nil
		}
	}
	return nil, nil
}

// func fetchStorageClass fetches the StorageClass by name from the cluster
func (v *VolumeRestoreCustomValidator) fetchStorageClass(ctx context.Context, name string) (*storagev1.StorageClass, error) {
	sc := storagev1.StorageClass{}
	err := v.Get(ctx, client.ObjectKey{Name: name}, &sc)
	if err != nil {
		return nil, err
	}
	return &sc, nil
}

// func fetchVolumeSnapshotClass fetches the VolumeSnapshotClass from the cluster
func (v *VolumeRestoreCustomValidator) fetchVolumeSnapshotClass(ctx context.Context, name string) (*snapshotsv1.VolumeSnapshotClass, error) {
	var vsc snapshotsv1.VolumeSnapshotClass
	err := v.Get(ctx, client.ObjectKey{Name: name}, &vsc)
	if err != nil {
		return nil, err
	}
	return &vsc, nil
}

// ValidateCreate implements webhook.CustomValidator so a webhook will be registered for the type VolumeRestore.
func (v *VolumeRestoreCustomValidator) ValidateCreate(ctx context.Context, obj *v1alpha1.VolumeRestore) (admission.Warnings, error) {
	log := volumerestorelog.WithValues("volumerestore", obj.Name, "namespace", obj.Namespace)
	log.Info("Validation for VolumeRestore upon creation")

	// ValidateCreate steps for VolumeRestore:
	// 1. Fetch VolumeSnapshot (spec.snapshotName). Not found -> reject.
	volumeSnapshot, err := v.fetchVolumeSnapshot(ctx, obj.Spec.SnapshotName, obj.Namespace)
	if err != nil {
		log.Error(err, "failed to fetch VolumeSnapshot", "snapshotName", obj.Spec.SnapshotName)
		return admission.Warnings{"failed to fetch VolumeSnapshot"}, err
	}
	// 3. Resolve target StorageClassName: spec value, or cluster default if nil (list SCs, find is-default-class annotation).
	sc := ""
	if obj.Spec.StorageClassName == nil {
		gotSC, err := v.fetchDefaultClusterSC(ctx)
		if err != nil || gotSC == "" {
			log.Error(err, "storage class name not set and no default storage classname for cluster")
			return admission.Warnings{"storage class name not set and no default storage classname for cluster"}, err
		}
		sc = gotSC
	} else {
		sc = *obj.Spec.StorageClassName
	}
	// 4. Fetch that StorageClass. Fetch VolumeSnapshot's VolumeSnapshotClass, get its Driver. Compare to StorageClass.Provisioner-> mismatch reject.
	storageClass, err := v.fetchStorageClass(ctx, sc)
	if err != nil {
		log.Error(err, "Error fetching storage className")
		return admission.Warnings{"Error fetching storage class"}, err
	}
	var volumeSnapshotClass *snapshotsv1.VolumeSnapshotClass
	if volumeSnapshot.Spec.VolumeSnapshotClassName == nil {
		vsc, err := v.fetchDefaultVolumeSnapshotClass(ctx)
		if err != nil {
			log.Error(err, "Unable to fetch cluster default VolumeSnapshotClass and it's not set in the volumesnapshot")
			return admission.Warnings{"Unable to fetch cluster default VolumeSnapshotClass and it's not set in the volumesnapshot"}, err
		} else if vsc == nil {
			err := fmt.Errorf("volumesnapshot %s does not have a VolumeSnapshotClass set and no default class found", obj.Spec.SnapshotName)
			log.Error(err, "snapshot class not set and no default")
			return admission.Warnings{err.Error()}, err
		}
		volumeSnapshotClass = vsc
	} else {
		volumeSnapshotClass, err = v.fetchVolumeSnapshotClass(ctx, *volumeSnapshot.Spec.VolumeSnapshotClassName)
		if err != nil {
			log.Error(err, "Error fetching volumeSnapshotClass")
			return admission.Warnings{"Error fetching volumeSnapshotClass"}, err
		}
	}
	if volumeSnapshotClass.Driver != storageClass.Provisioner {
		err = fmt.Errorf("VolumeSnapshotClass driver %q does not match StorageClass provisioner %q", volumeSnapshotClass.Driver, storageClass.Provisioner)
		log.Error(err, "")
		return admission.Warnings{err.Error()}, err
	}
	// 5. If spec.Storage set: compare against snapshot.Status.RestoreSize. spec.Storage < RestoreSize -> reject.
	if obj.Spec.Storage != nil && volumeSnapshot.Status.RestoreSize != nil {
		requestedSize := *obj.Spec.Storage
		restoreSize := *volumeSnapshot.Status.RestoreSize
		if requestedSize.Cmp(restoreSize) < 0 {
			err = fmt.Errorf("requested storage size %s is less than snapshot restore size %s", requestedSize.String(), restoreSize.String())
			log.Error(err, "")
			return admission.Warnings{err.Error()}, err
		}
	}

	return nil, nil
}

// ValidateUpdate implements webhook.CustomValidator so a webhook will be registered for the type VolumeRestore.
func (v *VolumeRestoreCustomValidator) ValidateUpdate(_ context.Context, oldObj, newObj *v1alpha1.VolumeRestore) (admission.Warnings, error) {
	volumerestorelog.Info("Validation for VolumeRestore upon update", "name", newObj.GetName())

	// TODO(user): fill in your validation logic upon object update.

	return nil, nil
}

// ValidateDelete implements webhook.CustomValidator so a webhook will be registered for the type VolumeRestore.
func (v *VolumeRestoreCustomValidator) ValidateDelete(_ context.Context, obj *v1alpha1.VolumeRestore) (admission.Warnings, error) {
	volumerestorelog.Info("Validation for VolumeRestore upon deletion", "name", obj.GetName())

	// TODO(user): fill in your validation logic upon object deletion.

	return nil, nil
}
