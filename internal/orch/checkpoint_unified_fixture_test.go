package orch

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"github.com/kuasar-sandbox/sandboxer/pkg/holder"
	"github.com/kuasar-sandbox/sandboxer/pkg/memorycheckpoint"
	"github.com/kuasar-sandbox/sandboxer/pkg/resource"
)

// Metadata-only fixture for the logical capture boundary. Process/data-path
// coverage uses startCheckpointHolder and real SDK readers instead.
type unifiedCaptureFixture struct {
	objects   *holder.Store
	id, owner string
	t         *testing.T
}

func testUnifiedCapture(t *testing.T, f sandboxFinalizerFixture, m store.RunPoolOwnership, adjust ...func(*memorycheckpoint.CaptureRecord)) *unifiedCaptureFixture {
	t.Helper()
	process, err := resource.IdentifyProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	owner, err := resource.NewClientID()
	if err != nil {
		t.Fatal(err)
	}
	frozen := memorycheckpoint.FrozenObject{Descriptor: memorycheckpoint.Descriptor{Version: 1, MemoryID: "memory-1", CheckpointID: m.RetirementCheckpointID, Size: 4096, MapRef: "file://capture.map@digest:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, Producer: process, Inode: 1, Captured: true, SnapshotRef: checkpointSnapshotRef, SandboxRef: checkpointSandboxRef, Capture: memorycheckpoint.CaptureIdentity{Run: memorycheckpoint.RunIdentity{SandboxID: f.sb.ID, InstanceID: f.sb.InstanceID, RunID: m.RunID}, OperationID: m.RetirementOperationID}}
	if err = frozen.Validate(); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(frozen)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := holder.NewStore(filepath.Join(f.sb.BaseDir, "checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	r := holder.Record{Version: holder.Version, ID: "memory-1", Owner: owner, Origin: holder.Origin{Kind: "memfd", Ref: "memory-1", Descriptor: encoded}, Metadata: &holder.Metadata{Role: "memory", Entry: "memory", Size: 4096, PayloadSize: 4096}, ExecutionRetired: true}
	c, err := memorycheckpoint.ProjectObject(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range adjust {
		change(c)
	}
	r.ExecutionRetired = c.RuntimeRetired
	if err = objects.Create(r); err != nil {
		t.Fatal(err)
	}
	return &unifiedCaptureFixture{objects, "memory-1", owner, t}
}
func (f *unifiedCaptureFixture) Update(change func(*memorycheckpoint.CaptureRecord)) error {
	return f.objects.Update(f.id, f.owner, func(r *holder.Record) error {
		c, err := memorycheckpoint.ProjectObject(*r)
		if err != nil {
			return err
		}
		change(c)
		r.ExecutionRetired = c.RuntimeRetired
		return nil
	})
}
func (f *unifiedCaptureFixture) Read() memorycheckpoint.CaptureRecord {
	f.t.Helper()
	r, err := f.objects.Read(f.id)
	if err != nil {
		f.t.Fatal(err)
	}
	c, err := memorycheckpoint.ProjectObject(r)
	if err != nil {
		f.t.Fatal(err)
	}
	return *c
}
func (f *unifiedCaptureFixture) Close() error { return nil }
