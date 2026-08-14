package controller

import (
	"testing"

	"github.com/rijojohn85/snapkeep/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestGenerateVolumeSnapshotName(t *testing.T) {
	tests := []struct {
		name string
		args v1alpha1.VolumeBackup
		want string
	}{
		{
			name: "happy path",
			args: v1alpha1.VolumeBackup{ObjectMeta: metav1.ObjectMeta{Name: "test-backup", Namespace: "default"}, Spec: v1alpha1.VolumeBackupSpec{}},
			want: "snapshot-test-backup",
		},
		{
			name: "empty name",
			args: v1alpha1.VolumeBackup{ObjectMeta: metav1.ObjectMeta{Name: "", Namespace: "default"}, Spec: v1alpha1.VolumeBackupSpec{}},
			want: "snapshot-",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := generateVolumeSnapshotName(test.args)
			if got != test.want {
				t.Errorf("GenerateVolumeSnapshotName() = %v, want %v", got, test.want)
			}
		})
	}
}
