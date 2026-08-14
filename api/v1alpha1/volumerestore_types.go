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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// VolumeRestoreSpec defines the desired state of VolumeRestore
type VolumeRestoreSpec struct {
	// name of storage class, if empty: defaults to cluster default
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// name of the snapshot to restore from
	// +required
	SnapshotName string `json:"snapshotName"`

	// access modes of the pvc
	// +required
	// +kubebuilder:validation:MinItems=1
	AccessModes []corev1.PersistentVolumeAccessMode `json:"accessModes"`

	// storage: the amount of storage required for the PVC
	// if left empty, it will be set to restore size from the volumesnapshot
	// +optional
	Storage *resource.Quantity `json:"storage,omitempty"`
}

// VolumeRestoreStatus defines the observed state of VolumeRestore.
type VolumeRestoreStatus struct {
	// name of the PVC to which data has been restored.
	PVCName string `json:"pvcName,omitempty"`
	// conditions represent the current state of the VolumeRestore resource.
	// Each condition has a unique type and reflects the status of a specific aspect of the resource.
	//
	// Standard condition types include:
	// - "Available": the resource is fully functional
	// - "Progressing": the resource is being created or updated
	// - "Degraded": the resource failed to reach or maintain its desired state
	//
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="PVCName",type=string,JSONPath=`.status.pvcName`

// VolumeRestore is the Schema for the volumerestores API
type VolumeRestore struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of VolumeRestore
	// +required
	Spec VolumeRestoreSpec `json:"spec"`

	// status defines the observed state of VolumeRestore
	// +optional
	Status VolumeRestoreStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// VolumeRestoreList contains a list of VolumeRestore
type VolumeRestoreList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []VolumeRestore `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &VolumeRestore{}, &VolumeRestoreList{})
		return nil
	})
}
