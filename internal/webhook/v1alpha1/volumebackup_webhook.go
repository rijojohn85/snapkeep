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

	snapshotsv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	rijojohnv1alpha1 "github.com/rijojohn85/snapkeep/api/v1alpha1"
)

// nolint:unused
// log is for logging in this package.
var volumebackuplog = logf.Log.WithName("volumebackup-resource")

// SetupVolumeBackupWebhookWithManager registers the webhook for VolumeBackup in the manager.
func SetupVolumeBackupWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &rijojohnv1alpha1.VolumeBackup{}).
		WithValidator(&VolumeBackupCustomValidator{Client: mgr.GetClient()}).
		Complete()
}

// TODO(user): EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!

// TODO(user): change verbs to "verbs=create;update;delete" if you want to enable deletion validation.
// NOTE: If you want to customise the 'path', use the flags '--defaulting-path' or '--validation-path'.
// +kubebuilder:webhook:path=/validate-rijojohn-rijojohn-xyz-v1alpha1-volumebackup,mutating=false,failurePolicy=fail,sideEffects=None,groups=rijojohn.rijojohn.xyz,resources=volumebackups,verbs=create;update,versions=v1alpha1,name=vvolumebackup-v1alpha1.kb.io,admissionReviewVersions=v1

// VolumeBackupCustomValidator struct is responsible for validating the VolumeBackup resource
// when it is created, updated, or deleted.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as this struct is used only for temporary operations and does not need to be deeply copied.
type VolumeBackupCustomValidator struct {
	// TODO(user): Add more fields as needed for validation
	client.Client
}

// ValidateCreate implements webhook.CustomValidator so a webhook will be registered for the type VolumeBackup.
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshotclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups="storage.k8s.io",resources=storageclasses,verbs=get;list;watch
func (v *VolumeBackupCustomValidator) ValidateCreate(ctx context.Context, obj *rijojohnv1alpha1.VolumeBackup) (admission.Warnings, error) {
	volumebackuplog.Info("Validation for VolumeBackup upon creation", "name", obj.GetName())
	// fetch pvc
	w, err := v.validateSCDriver(ctx, obj)
	if err != nil {
		return w, err
	}

	w, err = validatePreHookPostHook(obj)
	if err != nil {
		return w, err
	}

	return nil, nil
}

func validatePreHookPostHook(obj *rijojohnv1alpha1.VolumeBackup) (admission.Warnings, error) {
	if obj.Spec.PreHook != nil {
		if obj.Spec.PostHook == nil {
			err := fmt.Errorf("prehook is defined but posthook is not defined for volumeback:%s", obj.Name)
			return admission.Warnings{err.Error()}, err
		}

		// prehook and posthook pods should match
		if obj.Spec.PreHook.PodName != obj.Spec.PostHook.PodName {
			err := fmt.Errorf("prehook and posthook pod names do not match for volumebackup:%s", obj.Name)
			return admission.Warnings{err.Error()}, err
		}
		// prehook and posthook container names should match
		if obj.Spec.PostHook.ContainerName != obj.Spec.PreHook.ContainerName {
			err := fmt.Errorf("prehook and posthook container names do not match for volumebackup:%s", obj.Name)
			return admission.Warnings{err.Error()}, err
		}
		return nil, nil
	}
	// if prehook is nil, posthook also should be nil
	if obj.Spec.PostHook != nil {
		err := fmt.Errorf("posthook is defined but prehook is not defined for volumebackup:%s", obj.Name)
		return admission.Warnings{err.Error()}, err
	}
	return nil, nil
}

func (v *VolumeBackupCustomValidator) validateSCDriver(ctx context.Context, obj *rijojohnv1alpha1.VolumeBackup) (admission.Warnings, error) {
	var pvc corev1.PersistentVolumeClaim
	err := v.Get(ctx, client.ObjectKey{
		Namespace: obj.GetNamespace(),
		Name:      obj.Spec.PVCName,
	}, &pvc)
	if err != nil {
		volumebackuplog.Error(err, "Failed to fetch PVC", "name", obj.Spec.PVCName)
		return admission.Warnings{"PVC does not exist or could not be fetched"}, err
	}
	var pvcSc string
	if pvc.Spec.StorageClassName == nil {
		if rpvcSc, err := v.fetchDefaultClusterSC(ctx); err != nil {
			volumebackuplog.Error(err, "Failed to fetch default StorageClass")
			return admission.Warnings{"unable to fetch default storage class for cluster"}, err
		} else {
			pvcSc = rpvcSc
		}
	} else {
		pvcSc = *pvc.Spec.StorageClassName
	}
	if pvcSc == "" {
		err := fmt.Errorf("unable to fetch storage class for pvc: %s", obj.Spec.PVCName)
		volumebackuplog.Error(err, "no storage class found")
		return admission.Warnings{"empty storage class"}, err
	}
	var sc storagev1.StorageClass
	if err := v.Get(ctx, types.NamespacedName{Name: pvcSc}, &sc); err != nil {
		return admission.Warnings{"error fetching storage class"}, err
	}
	var volumeSnapshotClass snapshotsv1.VolumeSnapshotClass
	if err := v.Get(ctx, types.NamespacedName{Name: obj.Spec.VolumeSnapshotClassName}, &volumeSnapshotClass); err != nil {
		return admission.Warnings{"error fetching volume snapshot class"}, err
	}

	if sc.Provisioner != volumeSnapshotClass.Driver {
		// storage class provisioner is not the same as volumesnapshot driver
		err := fmt.Errorf("storage class provisioner %s is incompatible with volume snapshot class driver %s", sc.Provisioner, volumeSnapshotClass.Driver)
		return admission.Warnings{err.Error()}, err
	}
	return nil, nil
}

func (v *VolumeBackupCustomValidator) fetchDefaultClusterSC(ctx context.Context) (string, error) {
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

// ValidateUpdate implements webhook.CustomValidator so a webhook will be registered for the type VolumeBackup.
func (v *VolumeBackupCustomValidator) ValidateUpdate(_ context.Context, oldObj, newObj *rijojohnv1alpha1.VolumeBackup) (admission.Warnings, error) {
	volumebackuplog.Info("Validation for VolumeBackup upon update", "name", newObj.GetName())

	// TODO(user): fill in your validation logic upon object update.

	return nil, nil
}

// ValidateDelete implements webhook.CustomValidator so a webhook will be registered for the type VolumeBackup.
func (v *VolumeBackupCustomValidator) ValidateDelete(_ context.Context, obj *rijojohnv1alpha1.VolumeBackup) (admission.Warnings, error) {
	volumebackuplog.Info("Validation for VolumeBackup upon deletion", "name", obj.GetName())

	// TODO(user): fill in your validation logic upon object deletion.

	return nil, nil
}
