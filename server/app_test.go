package server

import "testing"

func TestResolveWorkerID(t *testing.T) {
	tests := []struct {
		name    string
		flagVal string
		envVal  string
		podName string
		want    int64
		wantErr bool
	}{
		{name: "flag priority", flagVal: "2", envVal: "3", podName: "idservice-1", want: 2},
		{name: "env priority over pod", envVal: "4", podName: "idservice-1", want: 4},
		{name: "pod 1 -> worker 1", podName: "idservice-1", want: 1},
		{name: "pod 4 -> worker 4", podName: "my-app-idservice-4", want: 4},
		{name: "pod 0 out of range", podName: "idservice-0", wantErr: true},
		{name: "pod 5 out of range", podName: "idservice-5", wantErr: true},
		{name: "pod invalid format", podName: "idservice", wantErr: true},
		{name: "pod non-numeric suffix", podName: "idservice-abc", wantErr: true},
		{name: "missing all defaults to 1", want: 1},
		{name: "flag zero invalid", flagVal: "0", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveWorkerID(tt.flagVal, tt.envVal, tt.podName)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got workerID=%d", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("got %d, want %d", got, tt.want)
			}
		})
	}
}
