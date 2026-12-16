package livesource

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
)

func TestTemplateLocator(t *testing.T) {
	host := strings.Repeat(strings.Repeat("a", 63)+".", 3) + strings.Repeat("b", 61)
	for _, address := range []string{host + ":65535", "[2001:db8::1]:1080", "127.0.0.1:55"} {
		r := Route{ExportID: uuid.NewString(), Address: address, ExpiresAt: 42}
		for _, rt := range []manifest.RuntimeIdentity{{}, {Basename: strings.Repeat("n", 255), Digest: strings.Repeat("a", 64)}} {
			encoded, err := r.Locator(rt)
			if err != nil {
				t.Fatal(err)
			}
			if len(host) == 253 && address == host+":65535" && !rt.IsZero() && len("bare-snp-"+encoded) != 770 {
				t.Fatal(len(encoded))
			}
			decoded, got, e := ParseLocator(encoded, !rt.IsZero())
			if e != nil || decoded != r || got != rt {
				t.Fatal(decoded, got, e)
			}
			if _, _, e := ParseLocator(encoded, rt.IsZero()); e == nil {
				t.Fatal("wrong view")
			}
			for _, bad := range []string{encoded + "=", encoded + "\n", encoded[:len(encoded)-1]} {
				if _, _, err = ParseLocator(bad, !rt.IsZero()); err == nil {
					t.Fatal("bad encoding")
				}
			}
		}
	}
	for _, addr := range []string{"a:01", "A:500", "0.0.0.0:22", "[::]:22", "[2001:0db8::1]:22", "1.2.3:8", "a:0"} {
		if _, _, err := Authority(addr); err == nil {
			t.Fatal(addr)
		}
	}
}
