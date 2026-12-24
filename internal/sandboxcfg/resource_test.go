package sandboxcfg

import (
	"errors"
	"runtime"
	"strings"
	"testing"

	rtconfig "github.com/kuasar-sandbox/sandboxer/pkg/config"
)

func TestDiffCOWResourceResolution(t *testing.T) {
	for _, tc := range []struct {
		name, nodeCache, nodeDirty, request, cache, dirty string
		reject                                            bool
	}{
		{"defaults", "", "", `{}`, "32MiB", "0", false},
		{"partial dirty", "128MiB", "", `{"diff_cow":{"max_dirty_size":"64MiB"}}`, "128MiB", "64MiB", false},
		{"final cache", "128MiB", "", `{"diff_cow":{"cache_size":"64MiB"}}`, "64MiB", "0", false},
		{"inherited explicit dirty", "128MiB", "64MiB", `{"diff_cow":{"cache_size":"32MiB"}}`, "", "", true},
		{"dirty without node cache", "", "", `{"diff_cow":{"max_dirty_size":"64MiB"}}`, "", "", true},
		{"small cache without dirty ceiling", "", "", `{"diff_cow":{"cache_size":"12KiB"}}`, "12KiB", "0", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := NodeResourcePolicy{DiffCOW: &DiffCOWPatch{}}
			if tc.nodeCache != "" {
				node.DiffCOW.CacheSize = &tc.nodeCache
			}
			if tc.nodeDirty != "" {
				node.DiffCOW.MaxDirtySize = &tc.nodeDirty
			}
			patch, err := ParseResourcePatch(tc.request)
			if err != nil {
				t.Fatal(err)
			}
			resources, err := ResolveResources(ResourceResolveInput{Node: node, Patch: patch})
			if tc.reject {
				if !errors.Is(err, ErrInvalidResourceRequest) {
					t.Fatalf("resolve error = %v", err)
				}
			} else if err != nil || resources.DiffCOW.CacheSize != tc.cache || resources.DiffCOW.MaxDirtySize != tc.dirty {
				t.Fatalf("resolved DiffCOW = %+v, %v", resources.DiffCOW, err)
			}
			if tc.nodeDirty == "" && node.DiffCOW.MaxDirtySize != nil {
				t.Fatalf("node dirty became explicit: %+v", node.DiffCOW)
			}
			if canonical, err := MarshalResourcePatch(patch); err != nil || canonical != tc.request {
				t.Fatalf("stored request = %q, %v", canonical, err)
			}
		})
	}
}

func TestDiffCOWDiscardPolicyResolution(t *testing.T) {
	for _, tc := range []struct {
		name, node, request, want string
	}{
		{"default", "", `{}`, ""},
		{"node manual", "manual", `{}`, "manual"},
		{"node retained by cache patch", "manual", `{"diff_cow":{"cache_size":"64MiB"}}`, "manual"},
		{"request manual", "auto", `{"diff_cow":{"discard":"manual"}}`, "manual"},
		{"request auto", "manual", `{"diff_cow":{"discard":"auto"}}`, "auto"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := NodeResourcePolicy{}
			if tc.node != "" {
				node.DiffCOW = &DiffCOWPatch{Discard: stringPtr(tc.node)}
			}
			patch, err := ParseResourcePatch(tc.request)
			if err != nil {
				t.Fatal(err)
			}
			for _, fromArtifact := range []bool{false, true} {
				// Artifact capacity applies to both E cold launches and S restores.
				// Mount policy is removed only by the memory-restore renderer.
				resources, err := ResolveResources(ResourceResolveInput{Node: node, Patch: patch,
					Restore: fromArtifact, ArtifactCapacity: &rtconfig.CapacityConfig{CPU: 2, Memory: "2GiB"}})
				if err != nil || resources.DiffCOW.Discard != tc.want {
					t.Fatalf("artifact=%t: DiffCOW=%+v, err=%v", fromArtifact, resources.DiffCOW, err)
				}
				wantMode := tc.want
				if wantMode == "" {
					wantMode = "auto"
				}
				if got, err := resources.DiffCOW.DiscardMode(); err != nil || got != wantMode {
					t.Fatalf("resolved discard mode=%q, err=%v", got, err)
				}
			}
			if canonical, err := MarshalResourcePatch(patch); err != nil || canonical != tc.request {
				t.Fatalf("request policy changed: %q, %v", canonical, err)
			}
			if node.DiffCOW != nil && *node.DiffCOW.Discard != tc.node {
				t.Fatal("node policy changed")
			}
		})
	}
}

func TestDiffCOWPresenceAndProgrammaticValidation(t *testing.T) {
	for _, raw := range []string{`{}`, `{"diff_cow":{}}`, `{"diff_cow":{"cache_size":"12KiB"}}`, `{"diff_cow":{"discard":"manual"}}`} {
		got, err := MergeMetadata(map[string]string{NsResource: raw}, nil)
		if err != nil || got[NsResource] != raw {
			t.Errorf("persist %s = %v, %v", raw, got, err)
		}
	}
	for _, cow := range []*DiffCOWPatch{
		{CacheSize: stringPtr("")}, {MaxDirtySize: stringPtr("")},
		{Discard: stringPtr("")}, {Discard: stringPtr("off")},
	} {
		if err := ValidateNodeResourcePolicy(NodeResourcePolicy{DiffCOW: cow}, false); err == nil {
			t.Errorf("node accepted %+v", cow)
		}
		if _, err := MergeResourcePatch(ResourcePatch{DiffCOW: cow}, ResourcePatch{DiffCOW: &DiffCOWPatch{
			CacheSize: stringPtr("64MiB"), MaxDirtySize: stringPtr("32MiB"), Discard: stringPtr("auto"),
		}}); err == nil {
			t.Errorf("merge hid explicit empty leaf in %+v", cow)
		}
	}
	base := ResourcePatch{DiffCOW: &DiffCOWPatch{CacheSize: stringPtr("128MiB"), Discard: stringPtr("manual")}}
	over := ResourcePatch{DiffCOW: &DiffCOWPatch{MaxDirtySize: stringPtr("64MiB"), Discard: stringPtr("auto")}}
	merged, err := MergeResourcePatch(base, over)
	if err != nil {
		t.Fatal(err)
	}
	if *merged.DiffCOW.Discard != "auto" {
		t.Fatal("discard override did not replace the inherited policy")
	}
	*merged.DiffCOW.CacheSize, *merged.DiffCOW.MaxDirtySize, *merged.DiffCOW.Discard = "8MiB", "4MiB", "manual"
	if *base.DiffCOW.CacheSize != "128MiB" || *over.DiffCOW.MaxDirtySize != "64MiB" || base.DiffCOW.MaxDirtySize != nil ||
		*base.DiffCOW.Discard != "manual" || *over.DiffCOW.Discard != "auto" {
		t.Fatal("merged DiffCOW shares input leaves")
	}
}

func TestParseResourcePatchStrictSchema(t *testing.T) {
	valid := []string{
		`{}`,
		`{"capacity":{}}`,
		`{"diff_cow":{}}`,
		`{"diff_cow":{"max_dirty_size":"64MiB"}}`,
		`{"diff_cow":{"discard":"auto"}}`,
		`{"diff_cow":{"discard":"manual"}}`,
		`{"capacity":{"cpu":2}}`,
		`{"capacity":{"memory":"2GiB"}}`,
		`{"allocatable":{"cpu":0.5,"memory":"256MiB"}}`,
		`{"startup":{"memory":"1GiB"}}`,
		`{"allocatable":{"memory":"1GiB"},"startup":{"memory":"512MiB"}}`,
		`{"capacity":{"cpu":4,"memory":"8GiB"},"allocatable":{"cpu":1.25,"memory":"512MiB"},"startup":{"memory":"2GiB"}}`,
	}
	for _, raw := range valid {
		if _, err := ParseResourcePatch(raw); err != nil {
			t.Errorf("ParseResourcePatch(%s): %v", raw, err)
		}
	}

	invalid := map[string]struct {
		raw  string
		path string
	}{
		"empty":               {``, NsResource},
		"null":                {`null`, NsResource},
		"array":               {`[]`, NsResource},
		"scalar":              {`true`, NsResource},
		"trailing":            {`{} {}`, NsResource},
		"duplicate root":      {`{"capacity":{},"capacity":{"cpu":2}}`, NsResource + " must be a valid JSON object"},
		"escaped duplicate":   {`{"capacity":{},"\u0063apacity":{"cpu":2}}`, NsResource + " must be a valid JSON object"},
		"duplicate leaf":      {`{"capacity":{"cpu":1,"cpu":2}}`, NsResource + " must be a valid JSON object"},
		"unknown root":        {`{"future":{}}`, NsResource},
		"cow unknown":         {`{"diff_cow":{"future":"4KiB"}}`, NsResource + ".diff_cow"},
		"cow null":            {`{"diff_cow":null}`, NsResource + ".diff_cow"},
		"cow duplicate":       {`{"diff_cow":{"cache_size":"4KiB","cache_size":"8KiB"}}`, NsResource},
		"cow wrong type":      {`{"diff_cow":{"cache_size":4096}}`, NsResource + ".diff_cow.cache_size"},
		"cow leaf null":       {`{"diff_cow":{"max_dirty_size":null}}`, NsResource + ".diff_cow.max_dirty_size"},
		"cow empty":           {`{"diff_cow":{"max_dirty_size":""}}`, NsResource + ".diff_cow.max_dirty_size"},
		"cow zero":            {`{"diff_cow":{"cache_size":"0"}}`, NsResource + ".diff_cow.cache_size"},
		"cow unit":            {`{"diff_cow":{"max_dirty_size":"4bits"}}`, NsResource + ".diff_cow.max_dirty_size"},
		"cow alignment":       {`{"diff_cow":{"cache_size":"7KiB"}}`, NsResource + ".diff_cow.cache_size"},
		"cow overflow":        {`{"diff_cow":{"cache_size":"9223372036854775808"}}`, NsResource + ".diff_cow.cache_size"},
		"cow invalid pair":    {`{"diff_cow":{"cache_size":"16MiB","max_dirty_size":"32MiB"}}`, NsResource + ".diff_cow.max_dirty_size"},
		"discard empty":       {`{"diff_cow":{"discard":""}}`, NsResource + ".diff_cow.discard"},
		"discard null":        {`{"diff_cow":{"discard":null}}`, NsResource + ".diff_cow.discard"},
		"discard wrong type":  {`{"diff_cow":{"discard":true}}`, NsResource + ".diff_cow.discard"},
		"discard unknown":     {`{"diff_cow":{"discard":"off"}}`, NsResource + ".diff_cow.discard"},
		"discard whitespace":  {`{"diff_cow":{"discard":" manual "}}`, NsResource + ".diff_cow.discard"},
		"discard case":        {`{"diff_cow":{"discard":"AUTO"}}`, NsResource + ".diff_cow.discard"},
		"discard duplicate":   {`{"diff_cow":{"discard":"auto","discard":"manual"}}`, NsResource},
		"control":             {`{"control":{}}`, NsResource + ".control is node-managed"},
		"overhead":            {`{"overhead":{"memory":"1MiB"}}`, NsResource + ".overhead is not request-configurable"},
		"watermark":           {`{"watermark_high":{}}`, NsResource + ".watermark_high is node-managed"},
		"sensor":              {`{"sensor":{}}`, NsResource + ".sensor is node-managed"},
		"deflate":             {`{"allocatable":{"deflate_on_oom":false}}`, NsResource + ".allocatable.deflate_on_oom is node-managed"},
		"capacity null":       {`{"capacity":null}`, NsResource + ".capacity"},
		"capacity array":      {`{"capacity":[]}`, NsResource + ".capacity"},
		"capacity unknown":    {`{"capacity":{"future":1}}`, NsResource + ".capacity"},
		"capacity cpu zero":   {`{"capacity":{"cpu":0}}`, NsResource + ".capacity.cpu"},
		"capacity cpu neg":    {`{"capacity":{"cpu":-1}}`, NsResource + ".capacity.cpu"},
		"capacity cpu float":  {`{"capacity":{"cpu":1.5}}`, NsResource + ".capacity.cpu"},
		"capacity cpu null":   {`{"capacity":{"cpu":null}}`, NsResource + ".capacity.cpu"},
		"capacity mem empty":  {`{"capacity":{"memory":""}}`, NsResource + ".capacity.memory"},
		"capacity mem bad":    {`{"capacity":{"memory":"many"}}`, NsResource + ".capacity.memory"},
		"capacity mem zero":   {`{"capacity":{"memory":"0"}}`, NsResource + ".capacity.memory"},
		"capacity mem neg":    {`{"capacity":{"memory":"-1MiB"}}`, NsResource + ".capacity.memory"},
		"capacity mem null":   {`{"capacity":{"memory":null}}`, NsResource + ".capacity.memory"},
		"alloc cpu zero":      {`{"allocatable":{"cpu":0}}`, NsResource + ".allocatable.cpu"},
		"alloc cpu neg":       {`{"allocatable":{"cpu":-0.5}}`, NsResource + ".allocatable.cpu"},
		"alloc mem empty":     {`{"allocatable":{"memory":""}}`, NsResource + ".allocatable.memory"},
		"alloc cpu above cap": {`{"capacity":{"cpu":1},"allocatable":{"cpu":2}}`, NsResource + ".allocatable.cpu"},
		"alloc mem above cap": {`{"capacity":{"memory":"128MiB"},"allocatable":{"memory":"256MiB"}}`, NsResource + ".allocatable.memory"},
		"startup unknown":     {`{"startup":{"cpu":1}}`, NsResource + ".startup"},
		"startup mem zero":    {`{"startup":{"memory":"0MiB"}}`, NsResource + ".startup.memory"},
		"startup above cap":   {`{"capacity":{"memory":"1GiB"},"startup":{"memory":"2GiB"}}`, NsResource + ".startup.memory"},
	}
	for name, test := range invalid {
		t.Run(name, func(t *testing.T) {
			_, err := ParseResourcePatch(test.raw)
			if err == nil || !strings.Contains(err.Error(), test.path) {
				t.Fatalf("ParseResourcePatch(%s) error = %v, want path %q", test.raw, err, test.path)
			}
		})
	}
}

func TestResourceMetadataMergesLeavesAndCanonicalizes(t *testing.T) {
	base := map[string]string{
		NsResource: ` { "capacity" : { "memory" : "8GiB" }, "allocatable" : { "cpu" : 0.5 } } `,
		NsNetwork:  `{"hostname":"base"}`,
		"keep":     "base",
	}
	over := map[string]string{
		NsResource: `{"capacity":{"cpu":4},"allocatable":{"memory":"512MiB"},"startup":{"memory":"1GiB"}}`,
		NsNetwork:  `{"hostname":"over"}`,
	}
	merged, err := MergeMetadata(base, over)
	if err != nil {
		t.Fatal(err)
	}
	wantResource := `{"capacity":{"cpu":4,"memory":"8GiB"},"allocatable":{"cpu":0.5,"memory":"512MiB"},"startup":{"memory":"1GiB"}}`
	if merged[NsResource] != wantResource {
		t.Fatalf("resource merge = %s, want %s", merged[NsResource], wantResource)
	}
	if merged[NsNetwork] != over[NsNetwork] || merged["keep"] != "base" {
		t.Fatalf("ordinary namespaces changed semantics: %+v", merged)
	}
	if base[NsResource] == merged[NsResource] || over[NsResource] != `{"capacity":{"cpu":4},"allocatable":{"memory":"512MiB"},"startup":{"memory":"1GiB"}}` {
		t.Fatal("merge mutated an input map")
	}

	_, err = MergeMetadata(
		map[string]string{NsResource: `{"allocatable":{"deflate_on_oom":false}}`},
		map[string]string{NsResource: `{"capacity":{"cpu":8},"allocatable":{"cpu":8,"memory":"8GiB"}}`},
	)
	if err == nil || !strings.Contains(err.Error(), "deflate_on_oom") {
		t.Fatalf("valid high-priority patch hid invalid base: %v", err)
	}
}

func TestApplyCapacityPreservesResourceSiblings(t *testing.T) {
	meta := map[string]string{
		NsResource: `{"capacity":{"memory":"1GiB"},"allocatable":{"cpu":0.5,"memory":"256MiB"},"startup":{"memory":"512MiB"}}`,
		"keep":     "value",
	}
	got, err := ApplyCapacity(meta, 4, 8192)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"capacity":{"cpu":4,"memory":"8192MiB"},"allocatable":{"cpu":0.5,"memory":"256MiB"},"startup":{"memory":"512MiB"}}`
	if got[NsResource] != want || got["keep"] != "value" {
		t.Fatalf("ApplyCapacity = %+v, want resource %s", got, want)
	}
	if meta[NsResource] == got[NsResource] {
		t.Fatal("ApplyCapacity mutated its input")
	}
	for name, values := range map[string][2]int{
		"negative cpu":    {-1, 0},
		"negative memory": {0, -1},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ApplyCapacity(nil, values[0], values[1]); err == nil {
				t.Fatal("negative first-class capacity accepted")
			}
		})
	}
	if _, err := ApplyCapacity(map[string]string{NsResource: `{"control":{}}`}, 8, 8192); err == nil {
		t.Fatal("capacity overlay hid invalid existing resource")
	}
	canonicalEmpty, err := ApplyCapacity(map[string]string{NsResource: ` { } `}, 0, 0)
	if err != nil || canonicalEmpty[NsResource] != `{}` {
		t.Fatalf("empty resource canonicalization = %+v, %v", canonicalEmpty, err)
	}
}

func TestResolveResourcesDefaultsAndNormalization(t *testing.T) {
	resources, err := ResolveResources(ResourceResolveInput{})
	if err != nil {
		t.Fatal(err)
	}
	if resources.Capacity.CPU != 2 || resources.Capacity.Memory != "2GiB" ||
		resources.Allocatable.CPU != 2 || resources.Allocatable.Memory != "256MiB" {
		t.Fatalf("defaults = %+v", resources)
	}
	if resources.Overhead == nil || resources.Overhead.Memory != "32MiB" {
		t.Fatalf("overhead = %+v", resources.Overhead)
	}
	if resources.Allocatable.DeflateOnOOM == nil || !*resources.Allocatable.DeflateOnOOM {
		t.Fatalf("deflate_on_oom = %v", resources.Allocatable.DeflateOnOOM)
	}
	if resources.Startup == nil || resources.Startup.Memory != "2GiB" || resources.Control.Controller != "" ||
		resources.WatermarkHigh == nil || resources.WatermarkHigh.Ratio != 0.875 || resources.Control.Sensor != nil {
		t.Fatalf("static/default runtime-only fields = %+v", resources)
	}

	small, err := ResolveResources(ResourceResolveInput{Patch: mustResourcePatch(t, `{"capacity":{"cpu":1,"memory":"128MiB"}}`)})
	if err != nil {
		t.Fatal(err)
	}
	if small.Allocatable.CPU != 1 || small.Allocatable.Memory != "128MiB" {
		t.Fatalf("small inherited floor was not normalized: %+v", small)
	}
	if small.Allocatable.DeflateOnOOM != nil {
		t.Fatalf("no-balloon config rendered deflate_on_oom: %+v", small.Allocatable)
	}
	explicitMemory := "512MiB"
	_, err = ResolveResources(ResourceResolveInput{
		Node: NodeResourcePolicy{
			Capacity:    NodeCapacityPolicy{CPU: 2, Memory: "2GiB"},
			Allocatable: NodeAllocatablePolicy{Memory: &explicitMemory},
		},
		Patch: mustResourcePatch(t, `{"capacity":{"memory":"128MiB"}}`),
	})
	if !errors.Is(err, ErrInvalidResourceRequest) {
		t.Fatalf("explicit node allocatable above requested capacity error = %v", err)
	}

	configuredCPU := 2.0
	inheritedCPU, err := ResolveResources(ResourceResolveInput{
		Node:  NodeResourcePolicy{Allocatable: NodeAllocatablePolicy{CPU: &configuredCPU}},
		Patch: mustResourcePatch(t, `{"capacity":{"cpu":1}}`),
	})
	if err != nil || inheritedCPU.Allocatable.CPU != 1 {
		t.Fatalf("inherited node CPU normalization = %+v, %v", inheritedCPU, err)
	}
	badCapacityCPU, badAllocatableCPU := 1, 2.0
	_, err = ResolveResources(ResourceResolveInput{Patch: ResourcePatch{
		Capacity: &CapacityPatch{CPU: &badCapacityCPU}, Allocatable: &AllocatablePatch{CPU: &badAllocatableCPU},
	}})
	if !errors.Is(err, ErrInvalidResourceRequest) {
		t.Fatalf("explicit allocatable CPU above capacity error = %v", err)
	}
	badCapacityMemory, badAllocatableMemory := "128MiB", "256MiB"
	_, err = ResolveResources(ResourceResolveInput{Patch: ResourcePatch{
		Capacity: &CapacityPatch{Memory: &badCapacityMemory}, Allocatable: &AllocatablePatch{Memory: &badAllocatableMemory},
	}})
	if !errors.Is(err, ErrInvalidResourceRequest) {
		t.Fatalf("explicit allocatable memory above capacity error = %v", err)
	}
}

func TestResolveResourcesDynamicStartupAndNodeOwnership(t *testing.T) {
	const identity = "/run/real/controller.sock"
	resources, err := ResolveResources(ResourceResolveInput{
		Patch:                    mustResourcePatch(t, `{"capacity":{"cpu":8,"memory":"8GiB"}}`),
		Dynamic:                  true,
		ControllerSocketIdentity: identity,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resources.Allocatable.CPU != 8 || resources.Startup == nil || resources.Startup.Memory != "8GiB" ||
		resources.Control.Controller != identity {
		t.Fatalf("dynamic defaults = %+v", resources)
	}
	if resources.Control.CgroupPath != "" || resources.Control.CgroupFD != 0 || resources.Control.Sensor != nil ||
		resources.WatermarkHigh == nil || resources.WatermarkHigh.Ratio != 0.875 {
		t.Fatalf("node runtime capability/defaults were rendered: %+v", resources)
	}

	node := NodeResourcePolicy{Startup: &NodeStartupPolicy{Memory: "512MiB"}}
	adjusted, err := ResolveResources(ResourceResolveInput{
		Node:                     node,
		Patch:                    mustResourcePatch(t, `{"allocatable":{"memory":"1GiB"}}`),
		Dynamic:                  true,
		ControllerSocketIdentity: identity,
	})
	if err != nil || adjusted.Startup == nil || adjusted.Startup.Memory != "512MiB" {
		t.Fatalf("independent node startup headroom = %+v, %v", adjusted, err)
	}
	adjusted, err = ResolveResources(ResourceResolveInput{
		Node:                     node,
		Patch:                    mustResourcePatch(t, `{"capacity":{"memory":"256MiB"}}`),
		Dynamic:                  true,
		ControllerSocketIdentity: identity,
	})
	if err != nil || adjusted.Startup == nil || adjusted.Startup.Memory != "256MiB" {
		t.Fatalf("node startup upper-bound adjustment = %+v, %v", adjusted, err)
	}

	static, err := ResolveResources(ResourceResolveInput{
		Patch: mustResourcePatch(t, `{"allocatable":{"memory":"1GiB"},"startup":{"memory":"128MiB"}}`),
	})
	if err != nil || static.Startup == nil || static.Startup.Memory != "128MiB" {
		t.Fatalf("static independent startup = %+v, %v", static, err)
	}

	for name, input := range map[string]ResourceResolveInput{
		"above capacity": {
			Patch: mustResourcePatch(t, `{"startup":{"memory":"4GiB"}}`), Dynamic: true, ControllerSocketIdentity: identity,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ResolveResources(input); !errors.Is(err, ErrInvalidResourceRequest) {
				t.Fatalf("error = %v, want request rejection", err)
			}
		})
	}
}

func TestResolveResourcesRestoreCapacityConstraint(t *testing.T) {
	snapshot := &rtconfig.CapacityConfig{CPU: 4, Memory: "4GiB"}
	resources, err := ResolveResources(ResourceResolveInput{
		Patch:            mustResourcePatch(t, `{"capacity":{"cpu":4,"memory":"4096MiB"},"allocatable":{"memory":"512MiB"}}`),
		Restore:          true,
		ArtifactCapacity: snapshot,
	})
	if err != nil {
		t.Fatal(err)
	}
	if resources.Capacity != *snapshot || resources.Allocatable.CPU != 4 || resources.Allocatable.Memory != "512MiB" {
		t.Fatalf("restore resources = %+v", resources)
	}
	for name, raw := range map[string]string{
		"cpu mismatch":    `{"capacity":{"cpu":2}}`,
		"memory mismatch": `{"capacity":{"memory":"2GiB"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ResolveResources(ResourceResolveInput{Patch: mustResourcePatch(t, raw), Restore: true, ArtifactCapacity: snapshot})
			if !errors.Is(err, ErrInvalidResourceRequest) {
				t.Fatalf("restore mismatch error = %v", err)
			}
		})
	}
	if _, err := ResolveResources(ResourceResolveInput{Restore: true}); err == nil || errors.Is(err, ErrInvalidResourceRequest) {
		t.Fatalf("missing snapshot capacity error = %v", err)
	}
	explicitMemory := "512MiB"
	_, err = ResolveResources(ResourceResolveInput{
		Node: NodeResourcePolicy{
			Capacity:    NodeCapacityPolicy{CPU: 2, Memory: "2GiB"},
			Allocatable: NodeAllocatablePolicy{Memory: &explicitMemory},
		},
		Restore:          true,
		ArtifactCapacity: &rtconfig.CapacityConfig{CPU: 1, Memory: "128MiB"},
	})
	if !errors.Is(err, ErrInvalidResourceRequest) {
		t.Fatalf("explicit node allocatable above restore capacity error = %v", err)
	}
}

func TestValidateNodeResourcePolicy(t *testing.T) {
	if err := ValidateNodeResourcePolicy(NodeResourcePolicy{}, false); err != nil {
		t.Fatalf("default static policy: %v", err)
	}
	if err := ValidateNodeResourcePolicy(NodeResourcePolicy{Startup: &NodeStartupPolicy{Memory: "1GiB"}}, false); err != nil {
		t.Fatalf("static node policy rejected startup: %v", err)
	}
	if err := ValidateNodeResourcePolicy(NodeResourcePolicy{Startup: &NodeStartupPolicy{Memory: "1GiB"}}, true); err != nil {
		t.Fatalf("dynamic node policy rejected startup: %v", err)
	}
	badCPU := 3.0
	if err := ValidateNodeResourcePolicy(NodeResourcePolicy{Allocatable: NodeAllocatablePolicy{CPU: &badCPU}}, false); err == nil {
		t.Fatal("node allocatable CPU above capacity accepted")
	}
	capacity := NodeCapacityPolicy{CPU: 1, Memory: "128MiB"}
	inherited := NodeResourcePolicy{Capacity: capacity}
	inherited.ApplyDefaults()
	if inherited.Allocatable.Memory != nil {
		t.Fatalf("ApplyDefaults materialized inherited memory: %+v", inherited.Allocatable)
	}
	if err := ValidateNodeResourcePolicy(inherited, false); err != nil {
		t.Fatalf("inherited default above small capacity was rejected: %v", err)
	}
	resolvedInherited, err := ResolveResources(ResourceResolveInput{Node: inherited})
	if err != nil || resolvedInherited.Allocatable.Memory != "128MiB" {
		t.Fatalf("defaulted inherited runtime value = %+v, %v", resolvedInherited.Allocatable, err)
	}
	explicitDefault := "256MiB"
	if err := ValidateNodeResourcePolicy(NodeResourcePolicy{
		Capacity: capacity, Allocatable: NodeAllocatablePolicy{Memory: &explicitDefault},
	}, false); err == nil || !strings.Contains(err.Error(), "allocatable.memory") {
		t.Fatalf("explicit default above small capacity error = %v", err)
	}
	explicit := "64MiB"
	resolved, err := ResolveResources(ResourceResolveInput{Node: NodeResourcePolicy{
		Capacity: capacity, Allocatable: NodeAllocatablePolicy{Memory: &explicit},
	}})
	if err != nil || resolved.Allocatable.Memory != explicit {
		t.Fatalf("explicit runtime value = %+v, %v", resolved.Allocatable, err)
	}
	zero, one := 0.0, 1.0
	for _, ratio := range []*float64{&zero, &one} {
		if err := ValidateNodeResourcePolicy(NodeResourcePolicy{
			WatermarkHigh: &NodeWatermarkHighPolicy{Ratio: ratio},
		}, false); err == nil {
			t.Fatalf("invalid watermark ratio %v accepted", *ratio)
		}
	}
}

func mustResourcePatch(t *testing.T, raw string) ResourcePatch {
	t.Helper()
	patch, err := ParseResourcePatch(raw)
	if err != nil {
		t.Fatal(err)
	}
	return patch
}

func TestCloudHypervisorCPUCapacity(t *testing.T) {
	limit := 255
	if runtime.GOARCH == "amd64" {
		limit = 8192
	}
	for _, cpu := range []int{limit, limit + 1, 99999} {
		node := NodeResourcePolicy{Capacity: NodeCapacityPolicy{CPU: cpu}}
		if err := ValidateNodeResourcePolicy(node, false); (err != nil) != (cpu > limit) {
			t.Errorf("node capacity %d: %v", cpu, err)
		}
		patch := ResourcePatch{Capacity: &CapacityPatch{CPU: &cpu}}
		_, err := ResolveResources(ResourceResolveInput{Patch: patch})
		if (cpu > limit && !errors.Is(err, ErrInvalidResourceRequest)) || (cpu == limit && err != nil) {
			t.Errorf("requested capacity %d: %v", cpu, err)
		}
	}
}
