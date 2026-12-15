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
