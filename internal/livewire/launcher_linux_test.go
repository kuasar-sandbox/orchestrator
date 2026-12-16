package livewire

import (
	"os"
	"os/exec"
	"testing"
)

func TestLivePublisherSlots(t *testing.T) {
	if want := os.Getenv("KUASAR_TEST_PUBLISHER_SLOTS"); want != "" {
		if err := checkPublisherSlots(); (err == nil) != (want == "reserved") {
			t.Fatalf("slots %s: %v", want, err)
		}
		return
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	null, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer null.Close()
	other, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for name, files := range map[string][]*os.File{
		"reserved":   {null, null},
		"occupied-3": {other, null},
		"occupied-4": {null, other},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestLivePublisherSlots$")
			cmd.Env = append(os.Environ(), "KUASAR_TEST_PUBLISHER_SLOTS="+name)
			cmd.ExtraFiles = files
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("check publisher slots: %v\n%s", err, out)
			}
		})
	}
}
