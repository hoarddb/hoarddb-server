package server

import (
	"strings"
	"testing"
)

// TestCredentialClampEdgesDoNotFollowTheHost stays after A3: validateCredentialMaterial also guards the
// replicated user table (ring_users_replicated.go), so its edges are not part of the deleted users.json path.
func TestCredentialClampEdgesDoNotFollowTheHost(t *testing.T) {
	const parallelismCeiling = 16
	cases := []struct {
		name   string
		mutate func(*Argon2Params)
		want   string // "" means accepted
	}{
		{"parallelism lower guard: 0", func(p *Argon2Params) { p.Parallelism = 0 }, "its parallelism is 0 and a cluster accepts 1 to 16"},
		{"parallelism at the floor: 1", func(p *Argon2Params) { p.Parallelism = 1 }, ""},
		{"parallelism at the ceiling: 16", func(p *Argon2Params) { p.Parallelism = parallelismCeiling }, ""},
		{"parallelism upper guard: 17", func(p *Argon2Params) { p.Parallelism = parallelismCeiling + 1 }, "its parallelism is 17 and a cluster accepts 1 to 16"},
		{"parallelism upper guard: 255", func(p *Argon2Params) { p.Parallelism = 255 }, "its parallelism is 255 and a cluster accepts 1 to 16"},
		{"memory lower guard", func(p *Argon2Params) { p.Memory = defaultArgon2Memory - 1 }, "its memory cost is 65535 KiB and a cluster accepts 65536 to 131072 KiB"},
		{"memory upper guard", func(p *Argon2Params) { p.Memory = 2*defaultArgon2Memory + 1 }, "its memory cost is 131073 KiB and a cluster accepts 65536 to 131072 KiB"},
		{"iterations lower guard", func(p *Argon2Params) { p.Iterations = defaultArgon2Iterations - 1 }, "it takes 2 iterations and a cluster accepts 3 to 6"},
	}
	for _, procs := range []int{1, 64} {
		pinGOMAXPROCS(t, procs)
		for _, tc := range cases {
			material := clientMaterialOf(rootRecord("root"))
			tc.mutate(&material.Params)
			err := validateCredentialMaterial(material)
			switch {
			case tc.want == "" && err != nil:
				t.Errorf("GOMAXPROCS=%d %s: refused, want accepted: %v", procs, tc.name, err)
			case tc.want != "" && err == nil:
				t.Errorf("GOMAXPROCS=%d %s: accepted, want a refusal containing %q", procs, tc.name, tc.want)
			case tc.want != "" && !strings.Contains(err.Error(), tc.want):
				t.Errorf("GOMAXPROCS=%d %s: error %q does not contain %q", procs, tc.name, err, tc.want)
			}
		}
	}
}

// clientMaterialOf is the material a client sends for record: the stored mask nonce is the server's.
func clientMaterialOf(record UserRecord) CredentialMaterial {
	material := record.Credentials
	material.MaskNonce = ""
	return material
}
