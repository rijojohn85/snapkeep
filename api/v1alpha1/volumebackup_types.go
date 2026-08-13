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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type HookSpec struct {
	PodName       string   `json:"podName"`
	ContainerName string   `json:"containerName"`
	Command       []string `json:"command"`
}

// VolumeBackupSpec defines the desired state of VolumeBackup
// +kubebuilder:validation:XValidation:rule="has(self.preHook) == has(self.postHook)",message="prehook and posthook are required together"
type VolumeBackupSpec struct {
	// +required
	// +kubebuilder:validation:MinLength=3
	PVCName string `json:"pvcName"`
	// +required
	// +kubebuilder:validation:MinLength=3
	VolumeSnapshotClassName string `json:"volumeSnapshotClassName"`
	// +optional
	PreHook *HookSpec `json:"preHook,omitempty"`
	// +optional
	PostHook *HookSpec `json:"postHook,omitempty"`
}

// VolumeBackupStatus defines the observed state of VolumeBackup.
type VolumeBackupStatus struct {
	Phase        string `json:"phase"`
	SnapshotName string `json:"snapshotName"`
	ReadyToUse   bool   `json:"readyToUse"`
	// conditions represent the current state of the VolumeBackup resource.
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

// VolumeBackup is the Schema for the volumebackups API
type VolumeBackup struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of VolumeBackup
	// +required
	Spec VolumeBackupSpec `json:"spec"`

	// status defines the observed state of VolumeBackup
	// +optional
	Status VolumeBackupStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// VolumeBackupList contains a list of VolumeBackup
type VolumeBackupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []VolumeBackup `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &VolumeBackup{}, &VolumeBackupList{})
		return nil
	})
}
