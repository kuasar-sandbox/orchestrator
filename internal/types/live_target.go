package types

import (
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

// ImportState belongs to one sandbox incarnation. It is stored with the
// encrypted workspace plan and never projected into user metadata.
type ImportState struct {
	Revision                    uint64
	Imported, EverRan, Template bool
	Origin                      string
	Original                    ResumeSource
	Root                        *livesource.Source
	Cold                        bool
	Status                      []workspace.FrozenStatus
	Disks                       []LiveDiskBinding
	Create                      *LiveCreateReceivers `json:",omitempty"`
}

// LiveCreateReceivers is an immutable pre-handoff snapshot, scoped to this
// encrypted starting row and the precise checkpoint directory incarnation.
type LiveCreateReceivers struct {
	Device, Inode uint64
	Aliases       map[string]bool
}

type LiveDiskBinding struct {
	Name, Alias  string
	Source       livesource.Source
	Disk         rtconfig.DiskV1
	Locations    rtconfig.RefLocations
	Attempt, Run string
	Pending      bool
}

func (m *ImportState) HasLive() bool { return m != nil && (m.Root != nil || len(m.Disks) != 0) }

// FirstLiveImport distinguishes a new imported root from a template create,
// ordinary V2 migration or an existing sandbox with a Live data disk.
func (m *ImportState) FirstLiveImport() bool {
	return m != nil && m.Imported && m.Root != nil && !m.EverRan
}

// LiveSandboxOnly also covers a cold choice made at first Connect. Do not
// modify the admitted pair until this exact runner has reached readiness.
func (sb *Sandbox) LiveSandboxOnly() bool {
	m := sb.Import
	return m != nil && m.Root != nil && m.Original.Kind == ResumeSourceSnapshot &&
		(m.Cold || m.FirstLiveImport() && sb.LaunchMode == LaunchCold && sb.ResumeSource == m.Original)
}

// LiveColdAlias is local to the E-only projection of an imported S/E pair.
// A provisional cold launch can leave a complete or interrupted holder even
// after rollback. It must never claim the default whole-machine binding.
const LiveColdAlias = "cold"

func (m *ImportState) ColdSource() ResumeSource {
	e, err := livesource.Object(m.Original.SandboxRef)
	if err != nil {
		return ResumeSource{}
	}
	e.Source = LiveColdAlias
	return ResumeSource{Kind: ResumeSourceSandbox, Ref: e.String()}
}

// LaunchSource projects only a first cold Live restore. The unprojected
// durable source remains the ownership fence for commit, refresh and retry.
func (sb *Sandbox) LaunchSource() ResumeSource {
	if sb.LiveSandboxOnly() && sb.ResumeSource.Kind == ResumeSourceSnapshot && sb.ResumeSource == sb.Import.Original {
		return sb.Import.ColdSource()
	}
	return sb.ResumeSource
}
