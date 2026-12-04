package workspace

import "fmt"

// ValidateBuildPlan accepts inherited media and empty-slot declarations. New
// media choices belong to Sandbox Create/Attach, never a Build execution plan.
func ValidateBuildPlan(plan []Prepared) error {
	for _, p := range plan {
		if p.Disk != nil || p.DefaultFromSlot || p.AuthorizeLayers {
			return fmt.Errorf("build workspace %q: new disk media is not supported; inherit a frozen source or leave the slot empty", p.Name)
		}
	}
	return nil
}
func ValidateBuildEntries(entries []Entry) error {
	for _, e := range entries {
		if e.Disk != nil {
			return fmt.Errorf("build workspace %q: new disk media is not supported", e.Name)
		}
	}
	return nil
}
