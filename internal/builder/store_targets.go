package builder

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/ingest"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"github.com/kuasar-sandbox/sandboxer/pkg/artifact"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"github.com/kuasar-sandbox/sandboxer/pkg/sandbox"
)

// A simple IMG or assembled E is a single logical stream. All stores receive
// the same physical objects from one ingest, including the final Manifest.
func (p *buildPipeline) publishSelectedSource(role artifact.LogicalRole, source sparse.Source) (string, error) {
	a := p.artifacts
	writer, err := a.cfg.NewIngesterWithWriter(a.keyFn, nil, a.stores)
	if err != nil {
		return "", err
	}
	result, err := writer.Ingest(p.ctx, source, ingest.IngestOption{})
	if err != nil {
		return "", fmt.Errorf("publish %s: %w", role, err)
	}
	return "manifest://" + manifest.HexKey(result.ManifestKey), nil
}

func (p *buildPipeline) storeConfig(name string) manifest.Config {
	cfg := *p.artifacts.cfg
	cfg.Store.Endpoint = strings.TrimSpace(cfg.Store.Targets[name])
	cfg.Store.Targets = nil
	// A cached object from another origin is not proof of this copy.
	cfg.Cache = manifest.CacheConfig{}
	return cfg
}

// Graph publishers also own retained parent references and exact Bundle
// uploads. Run one native publisher per surviving destination with its own
// reader and the admission frozen by the first stage. No secret config files.
func (p *buildPipeline) publishStoreGraph(role artifact.LogicalRole, publish func(*artifact.Publisher) (artifact.PublishResult, error)) (string, error) {
	a := p.artifacts
	ad, err := a.stores.AdmitWrite(p.ctx)
	if err != nil {
		return "", err
	}
	var mu sync.Mutex
	var root string
	var mismatch bool
	err = a.stores.RunOnStores(p.ctx, func(name string) (retErr error) {
		cfg := p.storeConfig(name)
		cfg.Manifest.WriteGeneration = string(ad.Generation)
		storage, e := artifact.NewProcessStorageWithCustomerKey(&cfg, a.keyFn)
		if e != nil {
			return e
		}
		defer func() { retErr = errors.Join(retErr, storage.Close()) }()
		pub, e := artifact.NewManifestPublisher(storage, &cfg, a.locations, nil)
		if e != nil {
			return e
		}
		result, e := publish(pub)
		if e = errors.Join(e, pub.Close()); e != nil {
			return e
		}
		ref, e := validateImageClassPublicationResult(result, role)
		if e != nil {
			return e
		}
		report, e := result.Report()
		if e != nil {
			return e
		}
		if e = p.verifyStoreRefs(name, report); e != nil {
			return e
		}
		mu.Lock()
		defer mu.Unlock()
		if root != "" && root != ref {
			mismatch = true
		}
		root = ref
		return nil
	})
	if err != nil {
		return "", err
	}
	if mismatch {
		return "", errors.New("store graph publishers returned different root references")
	}
	return root, nil
}

// Read the complete reported graph directly from this target. Remote parents
// can be retained without issuing a Put. Named file references stay external.
func (p *buildPipeline) verifyStoreRefs(name string, report artifact.PublishReport) (retErr error) {
	if !report.Refs {
		return errors.New("cannot prove complete store publication without graph references")
	}
	cfg := p.storeConfig(name)
	verify := true
	cfg.Manifest.VerifyContent = &verify
	fetcher, err := cfg.NewFetcherWithKey(p.artifacts.customerKey)
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, fetcher.Close()) }()
	buf := make([]byte, 1<<20)
	for _, refs := range [][]string{report.SandboxRefs, report.SnapshotRefs} {
		for _, raw := range refs {
			if !strings.HasPrefix(raw, "manifest://") {
				continue
			}
			key, e := manifest.ParseKeyRef(raw)
			if e != nil {
				return e
			}
			src, e := fetcher.OpenManifest(p.ctx, key)
			if e != nil {
				return e
			}
			for off := uint64(0); off < src.Size(); {
				count := min(uint64(len(buf)), src.Size()-off)
				n, e := src.ReadAt(p.ctx, buf[:count], off)
				if e != nil || uint64(n) != count {
					return errors.Join(fmt.Errorf("incomplete store dependency %s at %d", raw, off), e, src.Close())
				}
				off += count
			}
			if e = src.Close(); e != nil {
				return e
			}
		}
	}
	return nil
}

func (p *buildPipeline) publishSelectedWorkspace(pub *artifact.Publisher, cfg *rtconfig.SandboxConfig, portable *rtconfig.PortableSandboxConfig) (result artifact.PublishResult, retErr error) {
	// sparse.Source does not promise concurrent reads. Each publisher needs a
	// separate input stream and assembly of the same frozen workspace.
	image, err := p.openCurrentImage()
	if err != nil {
		return result, err
	}
	defer func() { retErr = errors.Join(retErr, image.Close()) }()
	source, err := sandbox.AssembleSandboxE(p.ctx, image, portable)
	if err != nil {
		return result, err
	}
	bindings, err := rtconfig.PortableDiskSourcePaths(cfg, portable)
	if err != nil {
		return result, err
	}
	return pub.PublishSandboxGraph(p.ctx, source, p.phaseRunDir("workspace"), bindings)
}
