package builder

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gopkg.in/yaml.v3"
)

// A private Store endpoint lets the in-process publisher and child tools
// share one encryption/chunking pass and one all-destinations acknowledgement.
type manifestFanout struct {
	pb.UnimplementedStoreServer
	clients []pb.StoreClient
	conns   []*grpc.ClientConn
	server  *grpc.Server
	dir     string
}

func (f *manifestFanout) close() error {
	if f == nil {
		return nil
	}
	if f.server != nil {
		f.server.Stop()
	}
	var err error
	for _, c := range f.conns {
		err = errors.Join(err, c.Close())
	}
	if f.dir != "" {
		err = errors.Join(err, os.RemoveAll(f.dir))
	}
	return err
}

func startManifestFanout(primary *rtconfig.ManifestConfig, mirrors []string) (_ *manifestFanout, _ string, retErr error) {
	f := &manifestFanout{}
	defer func() {
		if retErr != nil {
			_ = f.close()
		}
	}()
	configs := []*rtconfig.ManifestConfig{primary}
	for i, path := range mirrors {
		cfg, err := rtconfig.LoadManifestConfig(path)
		if err != nil {
			return nil, "", fmt.Errorf("load manifest mirror %d: %w", i+1, err)
		}
		if cfg.Manifest.WriteGeneration != "" && cfg.Manifest.WriteGeneration != primary.Manifest.WriteGeneration {
			return nil, "", fmt.Errorf("manifest mirror %d has incompatible write_generation", i+1)
		}
		configs = append(configs, cfg)
	}
	seen := make(map[string]bool)
	var timeout time.Duration
	for i, cfg := range configs {
		ep := cfg.Store.Endpoint
		if filepath.IsAbs(ep) {
			ep = "unix://" + ep
		}
		if ep == "" || seen[ep] {
			return nil, "", fmt.Errorf("manifest target %d has empty or duplicate store endpoint", i)
		}
		seen[ep] = true
		if cfg.Store.Timeout != "" {
			d, err := time.ParseDuration(cfg.Store.Timeout)
			if err != nil || d < 0 {
				return nil, "", fmt.Errorf("invalid store timeout for manifest target %d", i)
			}
			if d > 0 && (timeout == 0 || d < timeout) {
				timeout = d
			}
		}
		c, err := grpc.NewClient(ep, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, "", fmt.Errorf("manifest target %d: %w", i, err)
		}
		f.conns = append(f.conns, c)
		f.clients = append(f.clients, pb.NewStoreClient(c))
	}
	dir, err := os.MkdirTemp("", "build-store-")
	if err != nil {
		return nil, "", err
	}
	f.dir = dir
	socket := filepath.Join(dir, "store.sock")
	path := filepath.Join(dir, "manifest.yaml")
	cfg := *primary
	// Credentials are supplied by the authenticated task, never by the relay.
	cfg.Manifest.Key = ""
	cfg.Store.Endpoint = "unix://" + socket
	if timeout > 0 {
		cfg.Store.Timeout = timeout.String()
	}
	data, err := yaml.Marshal(&cfg)
	if err != nil {
		return nil, "", err
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		return nil, "", err
	}
	l, err := net.Listen("unix", socket)
	if err != nil {
		return nil, "", err
	}
	f.server = grpc.NewServer()
	pb.RegisterStoreServer(f.server, f)
	go func() { _ = f.server.Serve(l) }()
	*primary = cfg
	return f, path, nil
}

func (f *manifestFanout) AdmitWrite(ctx context.Context, req *pb.AdmitWriteRequest) (*pb.AdmitWriteResponse, error) {
	first, err := f.clients[0].AdmitWrite(ctx, req)
	if err != nil {
		return nil, err
	}
	g, ctx := errgroup.WithContext(ctx)
	for i, c := range f.clients[1:] {
		g.Go(func() error {
			resp, err := c.AdmitWrite(ctx, &pb.AdmitWriteRequest{Generation: first.Generation})
			if err != nil {
				return fmt.Errorf("mirror %d admission: %w", i+1, err)
			}
			if resp.Generation != first.Generation || !bytes.Equal(first.Salt, resp.Salt) {
				return fmt.Errorf("mirror %d returned incompatible generation or salt", i+1)
			}
			return nil
		})
	}
	return first, g.Wait()
}

func (f *manifestFanout) Get(req *pb.GetRequest, out grpc.ServerStreamingServer[pb.GetResponse]) error {
	stream, err := f.clients[0].Get(out.Context(), req)
	if err != nil {
		return err
	}
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if err := out.Send(msg); err != nil {
			return err
		}
	}
}

// Send each frame to all active destinations in parallel. Wait for the
// slowest before reading another frame to bound memory. A dedup response
// ends only that destination's stream.
func (f *manifestFanout) Put(in grpc.ClientStreamingServer[pb.PutRequest, pb.PutResponse]) error {
	ctx, cancel := context.WithCancel(in.Context())
	defer cancel()
	streams := make([]grpc.ClientStreamingClient[pb.PutRequest, pb.PutResponse], len(f.clients))
	var open errgroup.Group
	for i, c := range f.clients {
		open.Go(func() error {
			stream, err := c.Put(ctx)
			if err != nil {
				cancel()
				return fmt.Errorf("open manifest target %d: %w", i, err)
			}
			streams[i] = stream
			return nil
		})
	}
	if err := open.Wait(); err != nil {
		return err
	}
	var wrote atomic.Bool
	for {
		frame, err := in.Recv()
		if err != nil && err != io.EOF {
			return err
		}
		end := err == io.EOF
		var group errgroup.Group
		for i, stream := range streams {
			if stream == nil {
				continue
			}
			group.Go(func() error {
				if !end {
					err := stream.Send(frame)
					if err == nil {
						return nil
					}
					if err != io.EOF {
						cancel()
						return fmt.Errorf("send manifest target %d: %w", i, err)
					}
				}
				resp, err := stream.CloseAndRecv()
				if err != nil {
					cancel()
					return fmt.Errorf("commit manifest target %d: %w", i, err)
				}
				if resp.IsNew {
					wrote.Store(true)
				}
				streams[i] = nil
				return nil
			})
		}
		if err := group.Wait(); err != nil {
			return err
		}
		if end {
			return in.SendAndClose(&pb.PutResponse{IsNew: wrote.Load()})
		}
	}
}
