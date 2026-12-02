package orch

import (
	"archive/zip"
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/accelerator/pkg/tarstream"
	"github.com/kuasar-sandbox/orchestrator/internal/placement"
	"golang.org/x/sys/unix"
)

func writeRuntimeLabelBundle(t *testing.T, path, digest string) {
	t.Helper()
	var b bytes.Buffer
	w := zip.NewWriter(&b)
	if _, err := w.CreateHeader(&zip.FileHeader{Name: tarstream.DigestMarkerPrefix + digest, Method: zip.Store}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := append(make([]byte, (2<<20)-b.Len()), b.Bytes()...)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeLabelsUsesDeclaredDigestAndLexicalDirectory(t *testing.T) {
	root := t.TempDir()
	local, release := filepath.Join(root, "local"), filepath.Join(root, "release")
	for _, dir := range []string{local, release} {
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(path, digest string) {
		writeRuntimeLabelBundle(t, path, digest)
	}
	digest := strings.Repeat("a", 64)
	write(filepath.Join(release, "primary.bundle"), digest)
	write(filepath.Join(release, "outside.bundle"), strings.Repeat("b", 64))
	write(filepath.Join(local, "sibling.bundle"), strings.Repeat("c", 64))
	primary := filepath.Join(local, "alias.bundle")
	if err := os.Symlink(filepath.Join(release, "primary.bundle"), primary); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(local, "bad.bundle"), []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(local, "subdir.bundle"), 0700); err != nil {
		t.Fatal(err)
	}
	configured := map[string]string{"zone": "test", placement.RuntimeLabelPrefix + "spoof.bundle": "digest:" + digest}
	diagnostics := 0
	labels := RuntimeLabels(configured, primary, []string{"*.bundle"}, func(string, error) { diagnostics++ })
	if labels[placement.RuntimeLabelPrefix+"alias.bundle"] != "digest:"+digest || labels[placement.RuntimeLabelPrefix+"sibling.bundle"] != "digest:"+strings.Repeat("c", 64) {
		t.Fatalf("wrong inventory: %v", labels)
	}
	if len(labels) != 3 || labels["zone"] != "test" || diagnostics != 1 || len(configured) != 2 {
		t.Fatalf("labels escaped lexical scope or changed config: %v diagnostics=%d", labels, diagnostics)
	}
}

func TestRuntimeLabelsConfiguredGlobUnion(t *testing.T) {
	dir := t.TempDir()
	names := []string{"primary.bundle", "sandbox-runtime.bundle-26.11.0.B002", "sandbox-runtime.erofs", "runtime", "runtime?.bundle"}
	digest := strings.Repeat("d", 64)
	for _, name := range names {
		writeRuntimeLabelBundle(t, filepath.Join(dir, name), digest)
	}
	if err := os.WriteFile(filepath.Join(dir, "unrelated.txt"), []byte("not a bundle"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name  string
		globs []string
		want  []string
	}{
		{name: "default", globs: []string{"*.bundle"}, want: []string{"primary.bundle", "runtime?.bundle"}},
		{name: "legacy", globs: []string{"*.bundle", "*.bundle-*", "*.erofs", "runtime"}, want: names},
		{name: "overlap", globs: []string{"*.bundle*", "*.bundle"}, want: []string{"primary.bundle", "sandbox-runtime.bundle-26.11.0.B002", "runtime?.bundle"}},
		{name: "primary excluded", globs: []string{"*.erofs"}, want: []string{"sandbox-runtime.erofs"}},
		{name: "escaped literal", globs: []string{`runtime\?.bundle`}, want: []string{"runtime?.bundle"}},
		{name: "nonmatching", globs: []string{"not-installed-*"}},
		{name: "empty", globs: []string{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			diagnostics := 0
			labels := RuntimeLabels(map[string]string{"zone": "z1"}, filepath.Join(dir, "primary.bundle"), tt.globs, func(string, error) { diagnostics++ })
			if diagnostics != 0 || len(labels) != len(tt.want)+1 || labels["zone"] != "z1" {
				t.Fatalf("labels = %v, diagnostics = %d", labels, diagnostics)
			}
			for _, name := range tt.want {
				if labels[placement.RuntimeLabelPrefix+name] != "digest:"+digest {
					t.Fatalf("missing %q: %v", name, labels)
				}
			}
		})
	}
}

func TestRuntimeLabelsEmptyGlobDoesNotReadDirectory(t *testing.T) {
	configured := map[string]string{"zone": "z1", placement.RuntimeLabelPrefix + "spoof.bundle": "digest:" + strings.Repeat("a", 64)}
	labels := RuntimeLabels(configured, filepath.Join(t.TempDir(), "missing", "runtime"), []string{}, func(path string, err error) {
		t.Fatalf("empty inventory touched %s: %v", path, err)
	})
	if len(labels) != 1 || labels["zone"] != "z1" || len(configured) != 2 {
		t.Fatalf("wrong empty inventory: %v, source %v", labels, configured)
	}
}

func TestRuntimeLabelsBroadGlobSkipsNonregularCandidates(t *testing.T) {
	dir := t.TempDir()
	digest := strings.Repeat("a", 64)
	writeRuntimeLabelBundle(t, filepath.Join(dir, "runtime"), digest)
	if err := unix.Mkfifo(filepath.Join(dir, "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "fifo"), filepath.Join(dir, "fifo-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	writeRuntimeLabelBundle(t, filepath.Join(dir, "nested", "hidden.bundle"), digest)
	if err := os.Symlink(filepath.Join(dir, "nested"), filepath.Join(dir, "directory-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing"), filepath.Join(dir, "dangling")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "invalid"), []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	diagnostics := map[string]bool{}
	labels := RuntimeLabels(nil, "file://"+filepath.Join(dir, "runtime"), []string{"*"}, func(path string, _ error) {
		diagnostics[filepath.Base(path)] = true
	})
	if len(labels) != 1 || labels[placement.RuntimeLabelPrefix+"runtime"] != "digest:"+digest {
		t.Fatalf("wrong inventory: %v", labels)
	}
	if len(diagnostics) != 2 || !diagnostics["invalid"] || !diagnostics["dangling"] {
		t.Fatalf("diagnostics = %v", diagnostics)
	}
}
