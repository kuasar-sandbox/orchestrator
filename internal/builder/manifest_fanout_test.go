package builder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
	storeclient "github.com/kuasar-sandbox/accelerator/pkg/store/client"
	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Block the first data frame on each independent server until all three
// receive it. A serial uploader cannot release the barrier.
type gatedStream struct {
	grpc.ServerStream
	gate func(context.Context) error
}

func (s *gatedStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if r, ok := m.(*pb.PutRequest); ok && len(r.GetData()) > 0 {
		return s.gate(s.Context())
	}
	return nil
}

func TestBuildManifestFanoutConcurrent(t *testing.T) {
	var arrivals atomic.Int32
	ready := make(chan struct{})
	var stores []*publicationFixture
	for range 3 {
		var entered atomic.Bool
		gate := func(ctx context.Context) error {
			if !entered.CompareAndSwap(false, true) {
				return nil
			}
			if arrivals.Add(1) == 3 {
				close(ready)
			}
			select {
			case <-ready:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		stores = append(stores, newPublicationFixture(t, grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			return next(srv, &gatedStream{stream, gate})
		})))
	}
	a := stores[0]
	p := a.pipeline(t, "fanout", a.localImageRef, nil, false, stores[1].manifestPath, stores[2].manifestPath)
	ref, err := p.publishImageTarget()
	if err != nil {
		t.Fatal(err)
	}
	if arrivals.Load() != 3 {
		t.Fatal("not all stores received data")
	}
	cfg, err := rtconfig.LoadManifestConfig(p.spec.Paths.ManifestConfig)
	if err != nil || cfg.Manifest.Key != "" || cfg.Store.Endpoint != p.artifacts.cfg.Store.Endpoint {
		t.Fatalf("invalid child config: %v", err)
	}
	for i, f := range stores {
		roots := publicationManifestRoots(t, f.storeRoot)
		if len(roots) != 1 || !strings.HasSuffix(ref, roots[0]) {
			t.Fatalf("store %d roots %v, ref %s", i, roots, ref)
		}
		if countPublicationFiles(t, filepath.Join(f.storeRoot, "chunk")) == 0 {
			t.Fatalf("no chunks on store %d", i)
		}
		err := filepath.WalkDir(a.storeRoot, func(path string, d os.DirEntry, e error) error {
			if e != nil || d.IsDir() {
				return e
			}
			rel, e := filepath.Rel(a.storeRoot, path)
			if e != nil {
				return e
			}
			x, e := os.ReadFile(path)
			if e != nil {
				return e
			}
			y, e := os.ReadFile(filepath.Join(f.storeRoot, rel))
			if e != nil {
				return e
			}
			if !bytes.Equal(x, y) {
				return errors.New("different object bytes")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestBuildManifestFanoutFailureRetry(t *testing.T) {
	a := newPublicationFixture(t)
	var fail atomic.Bool
	fail.Store(true)
	b := newPublicationFixture(t, grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		if fail.Load() && strings.HasSuffix(info.FullMethod, "/Put") {
			return status.Error(codes.Unavailable, "mirror offline")
		}
		return next(srv, stream)
	}))
	cfg := *a.cfg
	f, path, err := startManifestFanout(&cfg, []string{b.manifestPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.close(); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("temporary config remains: %v", err)
		}
	})
	client := func(ep string) *storeclient.Client {
		c, err := storeclient.New(ep, 1, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	ctx := context.Background()
	c := client(cfg.Store.Endpoint)
	ad, err := c.AdmitWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("multi-frame"), 128<<10)
	k := store.ContentKey(sha256.Sum256(data))
	put := func(c *storeclient.Client) (bool, error) { return c.Put(ctx, ad, store.PartitionChunk, k, data) }
	primary := client(a.cfg.Store.Endpoint)
	if _, err := put(primary); err != nil {
		t.Fatal(err)
	}
	if _, err := put(c); err == nil {
		t.Fatal("ignored mirror failure")
	}
	fail.Store(false)
	if fresh, err := put(c); err != nil || !fresh {
		t.Fatalf("retry: new=%v err=%v", fresh, err)
	}
	if fresh, err := put(c); err != nil || fresh {
		t.Fatalf("dedup: new=%v err=%v", fresh, err)
	}
	for _, reader := range []*storeclient.Client{c, primary, client(b.cfg.Store.Endpoint)} {
		found, got, err := reader.Get(ctx, store.PartitionChunk, k)
		if err != nil || !found || !bytes.Equal(got, data) {
			t.Fatalf("readback found=%v err=%v", found, err)
		}
	}
}

func TestBuildManifestFanoutReusedImage(t *testing.T) {
	a, b := newPublicationFixture(t), newPublicationFixture(t)
	ref := a.publishManifestImage(t)
	p := a.pipeline(t, "reuse", ref, nil, false, b.manifestPath)
	published, err := p.publishImageTarget()
	if err != nil {
		t.Fatal(err)
	}
	roots := publicationManifestRoots(t, b.storeRoot)
	if len(roots) != 1 || !strings.HasSuffix(published, roots[0]) {
		t.Fatalf("mirror missing reused image: %v %s", roots, published)
	}
}

func TestBuildManifestFanoutConfiguration(t *testing.T) {
	a, b := newPublicationFixture(t), newPublicationFixture(t)
	if _, _, err := startManifestFanout(a.cfg, []string{a.manifestPath}); err == nil {
		t.Fatal("duplicate endpoint accepted")
	}
	cfg := *a.cfg
	cfg.Manifest.WriteGeneration = "G2"
	if _, _, err := startManifestFanout(&cfg, []string{b.manifestPath}); err == nil {
		t.Fatal("incompatible generation accepted")
	}
}
