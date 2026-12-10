package server

import (
	"crypto/rand"
	"encoding/base64"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage/kvfault"
)

func userTestServer(t *testing.T) *Server {
	t.Helper()
	keyring, err := buildTestKeyring(t.TempDir(), discardLogger())
	if err != nil {
		t.Fatalf("buildTestKeyring: %v", err)
	}
	am := NewAuthManager(AuthOptions{
		Keyring: keyring,
	}, discardLogger())
	return &Server{
		config:      &config.Config{Server: config.ServerConfig{NodeID: "node-a", Listen: "127.0.0.1:1"}, Storage: config.StorageConfig{DataDir: t.TempDir()}},
		logger:      discardLogger(),
		auth:        am,
		authReqSeen: make(map[string]time.Time),
		dataStore:   &serverData{dbs: make(map[string]*inMemoryDB)},
		kv:          kvfault.New(),
	}
}

func testCredential(t *testing.T, password string) UserCredential {
	t.Helper()
	params := defaultArgon2Params()
	salt := make([]byte, params.SaltLen)
	if _, err := rand.Read(salt); err != nil {
		t.Fatalf("salt: %v", err)
	}
	keys, err := authscram.Derive([]byte(password), salt, scramParams(params))
	if err != nil {
		t.Fatalf("derive: %v", err)
	}
	return UserCredential{
		Algo:      CredentialAlgo,
		Salt:      base64.StdEncoding.EncodeToString(salt),
		StoredKey: base64.StdEncoding.EncodeToString(keys.StoredKey[:]),
		ServerKey: base64.StdEncoding.EncodeToString(keys.ServerKey[:]),
		Params:    params,
	}
}

// testHash returns a valid base64 32-byte value for tests that only exercise
// the store logic, not a real Argon2 derivation.
// legacyTestCredential derives password in the legacy wire's form at the default work factor:
// algo scram-argon2id with the two keys.
func legacyTestCredential(password string) (UserCredential, error) {
	salted, err := NewRingCredential(password)
	if err != nil {
		return UserCredential{}, err
	}
	return UserCredential{Algo: salted.Algo, Salt: base64.StdEncoding.EncodeToString(salted.Salt),
		StoredKey: base64.StdEncoding.EncodeToString(salted.StoredKey), ServerKey: base64.StdEncoding.EncodeToString(salted.ServerKey),
		Params: defaultArgon2Params()}, nil
}

func testHash(seed string) string {
	b := make([]byte, 32)
	copy(b, seed)
	return base64.StdEncoding.EncodeToString(b)
}

// testSalt returns standard base64 of a 16-byte salt unique to seed, the
// shape the server now requires (BUG-0629): decoded length equals salt_len.
// testMaterial is client material with keys seeded by keySeed: the form NewCredential returns.
func testMaterial(saltSeed, keySeed string, params Argon2Params) CredentialMaterial {
	return CredentialMaterial{Algo: CredentialAlgo, Salt: testSalt(saltSeed), StoredKey: testHash(keySeed), ServerKey: testHash(keySeed + "/server"), Params: params}
}

func testSalt(seed string) string {
	salt := make([]byte, defaultArgon2SaltLen)
	copy(salt, seed)
	return base64.StdEncoding.EncodeToString(salt)
}

// recordForTest returns a copy of username's record, for a test that reads the store without
// holding its lock.
func (am *AuthManager) recordForTest(username string) (UserRecord, bool) {
	am.mu.RLock()
	defer am.mu.RUnlock()
	record, ok := am.users[username]
	if !ok {
		return UserRecord{}, false
	}
	return *record, true
}
