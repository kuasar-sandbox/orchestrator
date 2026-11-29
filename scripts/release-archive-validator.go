//go:build ignore

package main

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
)

type entryContract struct {
	typeflag byte
	mode     int64
}

var archiveContract = map[string]entryContract{
	"./bin/run-cluster-ctl":                                     {typeflag: tar.TypeReg, mode: 0o755},
	"./lib/":                                                    {typeflag: tar.TypeDir, mode: 0o755},
	"./lib/cluster-ctl/":                                        {typeflag: tar.TypeDir, mode: 0o755},
	"./lib/cluster-ctl/ld.so":                                   {typeflag: tar.TypeReg, mode: 0o755},
	"./lib/cluster-ctl/libc.so.6":                               {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/libdl.so.2":                              {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/libfdb_c.so":                             {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/liblzma.so.5":                            {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/libm.so.6":                               {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/libpthread.so.0":                         {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/libresolv.so.2":                          {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/librt.so.1":                              {typeflag: tar.TypeReg, mode: 0o644},
	"./lib/cluster-ctl/libz.so.1":                               {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/":                     {typeflag: tar.TypeDir, mode: 0o755},
	"./share/licenses/orchestrator/native/Apache-2.0":           {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/GPL-2":                {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/LGPL-2.1":             {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/foundationdb/":        {typeflag: tar.TypeDir, mode: 0o755},
	"./share/licenses/orchestrator/native/foundationdb/LICENSE": {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/libc6/":               {typeflag: tar.TypeDir, mode: 0o755},
	"./share/licenses/orchestrator/native/libc6/copyright":      {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/liblzma5/":            {typeflag: tar.TypeDir, mode: 0o755},
	"./share/licenses/orchestrator/native/liblzma5/copyright":   {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/runtime.json":         {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/native/zlib1g/":              {typeflag: tar.TypeDir, mode: 0o755},
	"./share/licenses/orchestrator/native/zlib1g/copyright":     {typeflag: tar.TypeReg, mode: 0o644},
	"./":                                            {typeflag: tar.TypeDir, mode: 0o755},
	"./bin/":                                        {typeflag: tar.TypeDir, mode: 0o755},
	"./deploy/":                                     {typeflag: tar.TypeDir, mode: 0o755},
	"./bin/node-ctl":                                {typeflag: tar.TypeReg, mode: 0o755},
	"./bin/cluster-ctl":                             {typeflag: tar.TypeReg, mode: 0o755},
	"./bin/node-stub-ctl":                           {typeflag: tar.TypeReg, mode: 0o755},
	"./bin/e2b-key-ctl":                             {typeflag: tar.TypeReg, mode: 0o755},
	"./deploy/node-ctl.service":                     {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/node-proxy.service":                   {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/node-telemetry.service":               {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/node-telemetry.sysusers.conf":          {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/cluster-registry.service":             {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/cluster-router.service":               {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/cluster-placer.service":               {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/conductor.example.yaml":               {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/proxy.example.yaml":                   {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/telemetry.example.yaml":               {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/telemetry-fanout.example.yaml":        {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/telemetry-prometheus.example.yaml":    {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/telemetry-clickhouse.example.yaml":    {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/telemetry-query-only.example.yaml":    {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/registry.example.yaml":                {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/router.example.yaml":                  {typeflag: tar.TypeReg, mode: 0o644},
	"./deploy/placer.example.yaml":                  {typeflag: tar.TypeReg, mode: 0o644},
	"./share/licenses/orchestrator/project/LICENSE": {typeflag: tar.TypeReg, mode: 0o644},
}

func materialContract(name string) (entryContract, bool) {
	// Native licenses and provenance are fixed just like the runtime libraries.
	if strings.HasPrefix(name, "./share/licenses/orchestrator/native/") {
		return entryContract{}, false
	}
	for _, directory := range []string{
		"./share/",
		"./share/licenses/",
		"./share/licenses/orchestrator/",
	} {
		if name == directory {
			return entryContract{typeflag: tar.TypeDir, mode: 0o755}, true
		}
	}
	if !strings.HasPrefix(name, "./share/licenses/orchestrator/") {
		return entryContract{}, false
	}
	clean := path.Clean(strings.TrimPrefix(name, "./"))
	if clean == "." || strings.HasPrefix(clean, "../") || strings.Contains(clean, "/../") {
		return entryContract{}, false
	}
	if strings.HasSuffix(name, "/") {
		if name != "./"+clean+"/" {
			return entryContract{}, false
		}
		return entryContract{typeflag: tar.TypeDir, mode: 0o755}, true
	}
	if name != "./"+clean {
		return entryContract{}, false
	}
	return entryContract{typeflag: tar.TypeReg, mode: 0o644}, true
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: release-archive-validator <archive>")
		os.Exit(2)
	}
	if err := validateArchive(os.Args[1]); err != nil {
		fmt.Fprintf(os.Stderr, "release archive: %v\n", err)
		os.Exit(1)
	}
}

func validateArchive(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	gzipReader, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gzipReader.Close()

	seen := make(map[string]struct{}, len(archiveContract))
	tarReader := tar.NewReader(gzipReader)
	for {
		header, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}

		contract, ok := archiveContract[header.Name]
		if !ok {
			contract, ok = materialContract(header.Name)
			if !ok {
				return fmt.Errorf("unexpected member %q", header.Name)
			}
		}
		if _, ok := seen[header.Name]; ok {
			return fmt.Errorf("duplicate member %q", header.Name)
		}
		seen[header.Name] = struct{}{}

		if !matchesType(header.Typeflag, contract.typeflag) {
			return fmt.Errorf("member %q has type %q, want %q", header.Name, header.Typeflag, contract.typeflag)
		}
		if header.Mode != contract.mode {
			return fmt.Errorf("member %q has mode %#o, want %#o", header.Name, header.Mode, contract.mode)
		}
		if header.Uid != 0 || header.Gid != 0 {
			return fmt.Errorf("member %q has owner %d/%d, want 0/0", header.Name, header.Uid, header.Gid)
		}
		if header.Uname != "" || header.Gname != "" {
			return fmt.Errorf("member %q stores owner names %q/%q", header.Name, header.Uname, header.Gname)
		}
		if header.Linkname != "" {
			return fmt.Errorf("member %q stores link target %q", header.Name, header.Linkname)
		}
	}
	// Consume zero tar padding and check the gzip trailer too.
	var buffer [32 << 10]byte
	for {
		n, err := gzipReader.Read(buffer[:])
		for _, value := range buffer[:n] {
			if value != 0 {
				return errors.New("unexpected data after tar end marker")
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}

	for name := range archiveContract {
		if _, ok := seen[name]; !ok {
			return fmt.Errorf("missing member %q", name)
		}
	}
	return nil
}

func matchesType(actual, expected byte) bool {
	if expected == tar.TypeReg {
		return actual == tar.TypeReg || actual == tar.TypeRegA
	}
	return actual == expected
}
