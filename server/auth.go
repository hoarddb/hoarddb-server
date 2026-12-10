package server

import (
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/authrules"
	"github.com/hoarddb/hoarddb-server/authscram"
	"github.com/hoarddb/hoarddb-server/clusterpepper"
	"github.com/hoarddb/hoarddb-server/transport"
	"github.com/hoarddb/hoarddb-server/version"
)

// Version is the server version reported on the wire and in the startup log.
// It is the version package's value (devel on a plain build, the tag under
// ldflags), so the flag, the log, the audit header and
// AuthResponse.ServerVersion all read one source.
var Version = version.Version

// common errors returned by the auth layer.
var (
	ErrUserNotFound = errors.New("user not found")
	ErrUserDisabled = errors.New("user is disabled")
	ErrBadPassword  = errors.New("invalid password")
	ErrUserExists   = errors.New("user already exists")
	// ErrUserDroppedSince refuses a create whose drop fence predates a drop: the account it
	// names may be one that was dropped, so creating it again could bring it back.
	ErrUserDroppedSince = errors.New("a user was dropped since the users were read")
	// ErrTooManyGrants refuses a change that would give one account more grants than a reply can
	// carry (wire.MaxUserGrants).
	ErrTooManyGrants = errors.New("too many grants on one account")

	// ErrUsernameInvalid refuses an account name that holds a control character.
	ErrUsernameInvalid = errors.New("username is not allowed")

	// ErrReservedUsername refuses an account named for the node identity.
	ErrReservedUsername = errors.New("username is reserved")

	// ErrPepperKeyMissing means a record names a pepper key the keyring no
	// longer holds, so its peppered password cannot be verified. The cause is
	// almost always changed key material (the keyring or the deployment id),
	// not a wrong password, and the error says so (spec 6.2.1).
	ErrPepperKeyMissing = errors.New("password pepper key missing")

	// ErrLastAdmin refuses a mutation that would leave no enabled user with
	// user-manager, cluster-manager or root authority (spec 4.7).
	ErrLastAdmin = errors.New("refusing to remove the last administrator")
	// ErrUserVersion refuses an alter whose version does not match committed
	// state, so a concurrent grant is not silently dropped (spec 6.1).
	ErrUserVersion = errors.New("user config version mismatch")
	// ErrSaltReused refuses a creation whose salt already exists, because one
	// leaked salt must not become a table (spec 6.2).
	ErrSaltReused = errors.New("credential salt is already in use")
	// ErrTooManyUsers refuses creation past the supported ceiling (spec 9).
	ErrTooManyUsers = errors.New("user limit reached")

	// ErrUnknownRole is under every refusal of a role name that is not one of
	// the current roles. The caller named it, so it reaches the wire as
	// INVALID_ARGUMENT (BUG-0622).
	ErrUnknownRole = errors.New("unknown role")
	// ErrCredentialInvalid is under every refusal of credential material the
	// client derived: an unsupported algorithm, an empty or undecodable salt or
	// hash, a work factor outside the clamp. The client built it, so it reaches
	// the wire as INVALID_ARGUMENT (BUG-0622).
	ErrCredentialInvalid = errors.New("the credential is not acceptable")
	// ErrUsernameRequired is under the refusal of a create with an empty name.
	ErrUsernameRequired = errors.New("a username is required")
)

// verifyUserHook, when non-nil, runs immediately before VerifyUser's Argon2
// derivation. Tests use it as an instrumented counter and a way to hold a
// derivation slot open. Nil in production.
var verifyUserHook func()

// Grant is one role bound to one database. DB is "*" for every database
// (spec 3.2): the same shape whether the grant is scoped or global.
type Grant struct {
	Role string `json:"role"`
	DB   string `json:"db"`
}

// CredentialMaterial is the password material for one user: the SCRAM-Argon2id record. Stored, its
// StoredKey and ServerKey are masked under the pepper with a nonce the masking node drew, never
// the keys themselves (see MaskNonce); sent by a client, the keys are unmasked and there is no
// nonce. PepperKID names the key material the pepper was derived from so rotation is a window,
// not a fleet re-auth.
type CredentialMaterial struct {
	Algo string `json:"algo"` // CredentialAlgo, the only accepted value
	Salt string `json:"salt"` // base64
	// MaskNonce is base64 of the 16 bytes the masking node drew; empty in material a client sends,
	// which carries the keys unmasked.
	MaskNonce string `json:"mask_nonce,omitempty"`
	// StoredKey and ServerKey are base64 of 32 bytes: masked under the pepper in a stored record,
	// unmasked in material a client sends over TLS.
	StoredKey string       `json:"stored_key"`
	ServerKey string       `json:"server_key"`
	Params    Argon2Params `json:"params"`
	PepperKID string       `json:"pepper_kid"`
}

// UserRecord is the one user shape, both persisted and in memory (spec 3.2).
// There is deliberately no second type with a mapping layer: two shapes to
// keep in sync is how a role edit goes missing.
type UserRecord struct {
	Username          string             `json:"user"`
	Roles             []Grant            `json:"roles"`
	Credentials       CredentialMaterial `json:"credentials"`
	Enabled           bool               `json:"enabled"`
	CreatedAt         time.Time          `json:"created_at"`
	PasswordChangedAt time.Time          `json:"password_changed_at"`
	// LoginGeneration moves whenever a login to this account must end: new
	// credentials or a disable. A member compares it, with CreatedAt, against
	// the record its sessions logged in to, so a change it saw only as a final
	// state (a disable undone, pushes coalesced) still ends them. Absent in
	// files written before it existed, which reads as 0.
	LoginGeneration uint32 `json:"login_generation,omitempty"`
	// FirstStart marks the root account a node creates for itself at its
	// first start. Two such accounts of one name are the same principal
	// meeting, not a re-created account: the first push to a new member
	// replaces its own with the cluster's and keeps the logins it served.
	FirstStart bool `json:"first_start,omitempty"`

	// standing is set only on the copy handed to the AUTH path, never on a
	// stored record, and is not persisted: it is the login standing taken
	// with the credentials that AUTH checked.
	standing *transport.LoginStanding

	// createdSeq and changedSeq are set only on a record installed from a
	// cluster's replicated table (ring user store spec 4.1, 6.3): the
	// state_seq that created the account (its incarnation) and the one that
	// last changed it. A non-zero createdSeq is the record's origin: its hash
	// is peppered with the cluster's password key, not this node's keyring.
	// Never persisted.
	createdSeq int64
	changedSeq int64
}

// RoleNames returns the distinct role names in first-seen order: the flat
// list a login reply carries, so there is exactly one stored shape (spec 3.2).
func (r *UserRecord) RoleNames() []string {
	if len(r.Roles) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(r.Roles))
	names := make([]string, 0, len(r.Roles))
	for _, grant := range r.Roles {
		if _, ok := seen[grant.Role]; ok {
			continue
		}
		seen[grant.Role] = struct{}{}
		names = append(names, grant.Role)
	}
	return names
}

// DatabaseNames returns the distinct database names in first-seen order.
func (r *UserRecord) DatabaseNames() []string {
	if len(r.Roles) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(r.Roles))
	names := make([]string, 0, len(r.Roles))
	for _, grant := range r.Roles {
		if _, ok := seen[grant.DB]; ok {
			continue
		}
		seen[grant.DB] = struct{}{}
		names = append(names, grant.DB)
	}
	return names
}

// hasAdminGrant reports whether the record holds the authority the
// last-administrator guard protects: root or user-manager on every database
// (authrules.CanAdministerUsers, ring user store spec 4.2 B8).
func (r *UserRecord) hasAdminGrant() bool {
	return grantsHaveAdmin(r.Roles)
}

// Argon2Params carries the password-hashing cost. JSON keeps the field names
// of the frozen users.json params object (spec 3.2); BSON carries the same names
// on the client-user-creation wire so a driver and the server agree field for field.
type Argon2Params struct {
	Memory      uint32 `json:"memory" bson:"memory"`
	Iterations  uint32 `json:"iterations" bson:"iterations"`
	Parallelism uint8  `json:"parallelism" bson:"parallelism"`
	SaltLen     int    `json:"salt_len" bson:"salt_len"`
	HashLen     int    `json:"hash_len" bson:"hash_len"`
}

// Default Argon2id parameters (server/auth.go's historical literals).
const (
	defaultArgon2Memory      uint32 = 65536
	defaultArgon2Iterations  uint32 = 3
	defaultArgon2Parallelism uint8  = 4
	defaultArgon2SaltLen     int    = 16
	defaultArgon2HashLen     int    = 32
)

func (p Argon2Params) withDefaults() Argon2Params {
	if p.Memory == 0 {
		p.Memory = defaultArgon2Memory
	}
	if p.Iterations == 0 {
		p.Iterations = defaultArgon2Iterations
	}
	if p.Parallelism == 0 {
		p.Parallelism = defaultArgon2Parallelism
	}
	if p.SaltLen <= 0 {
		p.SaltLen = defaultArgon2SaltLen
	}
	if p.HashLen <= 0 {
		p.HashLen = defaultArgon2HashLen
	}
	return p
}

// AuthOptions configures an AuthManager. It is a struct because the manager
// needs a pepper keyring, a deployment id, the derivation limits and the store's
// location — more parameters than a readable call site.
type AuthOptions struct {
	// Keyring supplies the per-node pepper key. A record installed from the
	// cluster's replicated table masks and checks under the cluster's password
	// key instead, so a cluster member sets no keyring.
	Keyring *Keyring
	// DeploymentID is the domain-separation suffix the pepper is derived
	// under (spec 6.2.1). It must match the value the keyring was built under, or stored
	// passwords stop verifying. Empty is valid.
	DeploymentID string
	// Master is the cluster master a pre-cluster user file recorded. Nothing
	// reads it now that users live in the cluster state.
	Master string
	// MaxDerivations bounds concurrent Argon2 derivations process-wide. <=0
	// uses GOMAXPROCS, which is the documented default (spec 14.7).
	MaxDerivations int
	// DerivationTimeout is how long a password AUTH waits for a derivation
	// slot before being answered AuthFailRateLimited. <=0 uses 5s.
	DerivationTimeout time.Duration
	// PasswordMinLength is the configured password_min_length, reported on
	// every AUTH_OK so the client that derives a new credential can apply it
	// (BUG-0493). It is passed through as configured, with no default here,
	// so the number a client enforces is the one the operator set.
	PasswordMinLength int32
	// ClusterMember is true on a node with cluster.enabled: its users are the
	// cluster's replicated table (ring user store spec 6.3), installed by the
	// table follower, so UsersPath is empty and every direct change refuses.
	ClusterMember bool
}

// AuthManager manages user accounts and checks their passwords.
type AuthManager struct {
	mu           sync.RWMutex
	users        map[string]*UserRecord
	keyring      *Keyring
	deploymentID string
	master       string
	version      uint64
	// dropSeq is the user_drop_seq of this store (ring-user-store.md 4.3, R3): it rises on every
	// drop, whichever path made it, and on every install, to at least the store version. It is not
	// persisted, so after a restart it starts at the loaded version and a fence read before the
	// restart is refused once rather than trusted.
	dropSeq int64
	loaded  bool
	// gate bounds concurrent Argon2 derivations; derivationTimeout is how
	// long an AUTH waits for a slot before being rate-limited (spec 3.8).
	gate              *derivationGate
	derivationTimeout time.Duration
	// passwordMinLength is reported on AUTH_OK; it is set once here and never
	// changes, so it is read without mu.
	passwordMinLength int32
	logger            *slog.Logger

	// clusterMember is set once at construction (AuthOptions); clusterKey
	// is the ring node's password key source, set when the node opens.
	clusterMember bool
	clusterKey    atomic.Pointer[clusterKeySource]

	// standingMu guards standings, the login standing of each account that
	// has logged in on this node since its credentials last changed. An entry
	// is taken while am.mu is held for reading and revoked while it is held
	// for writing, so a login and a revocation cannot interleave. One small
	// entry per account, nothing per bucket.
	standingMu sync.Mutex
	standings  map[string]*transport.LoginStanding
}

// standingLocked returns username's current login standing, making one if
// there is none. Caller holds am.mu, for reading or writing.
func (am *AuthManager) standingLocked(username string) *transport.LoginStanding {
	am.standingMu.Lock()
	defer am.standingMu.Unlock()
	if am.standings == nil {
		am.standings = make(map[string]*transport.LoginStanding)
	}
	standing, ok := am.standings[username]
	if !ok {
		standing = &transport.LoginStanding{}
		am.standings[username] = standing
	}
	return standing
}

// revokeLoginsLocked ends every session username opened under its current
// credentials: their standing is revoked, and the next login takes a new one.
// Caller holds am.mu for writing.
func (am *AuthManager) revokeLoginsLocked(username string) {
	am.standingMu.Lock()
	defer am.standingMu.Unlock()
	if standing, ok := am.standings[username]; ok {
		standing.Revoke()
		delete(am.standings, username)
	}
}

// derivationGate bounds concurrent Argon2 derivations process-wide. It is a
// semaphore, not a queue: a caller that cannot acquire a slot within the
// timeout is refused rather than left waiting forever, because a queued AUTH
// that never returns is its own failure mode (spec 3.8).
type derivationGate struct {
	slots chan struct{}
}

func newDerivationGate(size int) *derivationGate {
	if size < 1 {
		size = 1
	}
	return &derivationGate{slots: make(chan struct{}, size)}
}

func (g *derivationGate) acquire(timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case g.slots <- struct{}{}:
		return true
	case <-timer.C:
		return false
	}
}

func (g *derivationGate) release() {
	<-g.slots
}

// acquireDerivation reserves a slot in the process-wide Argon2 semaphore.
func (am *AuthManager) acquireDerivation() bool {
	return am.gate.acquire(am.derivationTimeout)
}

// releaseDerivation returns a slot acquired by acquireDerivation.
func (am *AuthManager) releaseDerivation() {
	am.gate.release()
}

// takeDerivation is acquireDerivation for a server-side derivation (root seeding, SetPassword, the
// cluster root credential): it waits behind logins rather than adding an Argon2 beside them, and a
// refusal after the gate's timeout names what was not done.
// The caller releases the slot with releaseDerivation.
func (am *AuthManager) takeDerivation(what string) error {
	if !am.acquireDerivation() {
		return fmt.Errorf("%s waited %s for a free password-hashing slot: %w", what, am.derivationTimeout, errDerivationBusy)
	}
	return nil
}

// NewAuthManager creates an AuthManager over the supplied options. The pepper
// key comes from the keyring — a manager never generates one, so no code path
// can mask a credential without a persisted or derived key.
func NewAuthManager(opts AuthOptions, logger *slog.Logger) *AuthManager {
	keyring := opts.Keyring
	if keyring == nil {
		keyring = &Keyring{}
	}
	maxDerivations := opts.MaxDerivations
	if maxDerivations <= 0 {
		maxDerivations = runtime.GOMAXPROCS(0)
	}
	derivationTimeout := opts.DerivationTimeout
	if derivationTimeout <= 0 {
		derivationTimeout = 5 * time.Second
	}
	am := &AuthManager{
		users:             make(map[string]*UserRecord),
		keyring:           keyring,
		deploymentID:      opts.DeploymentID,
		master:            opts.Master,
		gate:              newDerivationGate(maxDerivations),
		derivationTimeout: derivationTimeout,
		passwordMinLength: opts.PasswordMinLength,
		logger:            logger,
		clusterMember:     opts.ClusterMember,
	}
	// The keyring must know which kids a stored credential still names before
	// it prunes one. It is installed here, after am exists, and reads am.mu
	// under the keyring's lock; no AuthManager path may hold am.mu while
	// calling a keyring method, or the two locks deadlock.
	keyring.SetKeyInUse(am.CountPepperKID)
	return am
}

// CountPepperKID reports how many stored records name a pepper key. It is
// the keyring's prune guard: a key still named by a credential is never
// dropped, however old (spec 6.2.1). It takes am.mu.RLock and is called from
// under the keyring lock, so no AuthManager method may hold am.mu while
// calling a keyring method.
func (am *AuthManager) CountPepperKID(kid string) int {
	am.mu.RLock()
	defer am.mu.RUnlock()
	count := 0
	for _, record := range am.users {
		if record.Credentials.PepperKID == kid {
			count++
		}
	}
	return count
}

// SeedRootUser creates the root admin user with Argon2id-hashed password.
func (am *AuthManager) SeedRootUser(username, password string) error {
	if err := am.refuseInCluster("seed root user"); err != nil {
		return err
	}
	if err := checkUsernameNotReserved(username); err != nil {
		return fmt.Errorf("seed root user: %w", err)
	}
	if err := checkUsername(username); err != nil {
		return fmt.Errorf("seed root user: %w", err)
	}
	// Derive the key material before taking am.mu. The keyring's prune
	// callback reads am.mu, so taking am.mu first would be an ABBA deadlock
	// against the keyring's own lock.
	key := am.keyring.Current()
	if len(key.Bytes) == 0 {
		return errors.New("seed root user: no password pepper key loaded")
	}
	pepper := PepperForKey(key, am.deploymentID)
	material, err := am.deriveStored("seed root user", password, pepperMasker(pepper), key.ID)
	if err != nil {
		return err
	}

	am.mu.Lock()
	defer am.mu.Unlock()

	if _, exists := am.users[username]; exists {
		return fmt.Errorf("seed root user: %w", ErrUserExists)
	}

	now := time.Now().UTC()
	record := &UserRecord{
		Username:          username,
		Credentials:       material,
		Roles:             []Grant{{Role: authrules.RoleRoot, DB: authrules.AllDatabases}},
		Enabled:           true,
		CreatedAt:         now,
		PasswordChangedAt: now,
		FirstStart:        true,
	}
	am.users[username] = record
	am.logger.Info("root user seeded", "username", username, "roles", record.RoleNames())
	return nil
}

// deriveStored derives a stored credential from a plaintext the node holds, under a derivation slot,
// at the clients' work factor with a fresh salt, masked by mask for kid.
func (am *AuthManager) deriveStored(what, password string, mask credentialMasker, kid string) (CredentialMaterial, error) {
	if err := am.takeDerivation(what); err != nil {
		return CredentialMaterial{}, err
	}
	params := defaultArgon2Params()
	salt, keys, err := deriveServerSide(password, params)
	am.releaseDerivation()
	if err != nil {
		return CredentialMaterial{}, fmt.Errorf("%s: %w", what, err)
	}
	defer clearKeys(&keys)
	material, err := storedMaterial(mask, kid, salt, params, keys)
	if err != nil {
		return CredentialMaterial{}, fmt.Errorf("%s: %w", what, err)
	}
	return material, nil
}

// VerifyUser checks if the given password matches the stored credential.
//
// The record is copied under RLock and the lock is released before the
// Argon2id derivation runs. Holding a write lock across ~33 ms of hashing
// would serialize every AUTH in the process and defeat the derivation
// semaphore (spec 3.8).
func (am *AuthManager) VerifyUser(username, password string) (bool, error) {
	standing, err := am.verifyLogin(username, password)
	return standing != nil, err
}

// verifyLogin is VerifyUser returning the login standing taken together with
// the credentials it checked, so a change committed after that read revokes
// the session the login opens. It is nil exactly when the login failed.
func (am *AuthManager) verifyLogin(username, password string) (*transport.LoginStanding, error) {
	// A cluster member checks passwords under the cluster's password key and
	// asks for it first: without it no password can be checked, so nothing
	// is derived, for a known account or an unknown one (spec 5.5).
	var clusterKey clusterpepper.Key
	var clusterKID string
	if am.clusterMember {
		key, kid, err := am.passwordKey()
		if err != nil {
			return nil, err
		}
		clusterKey, clusterKID = key, kid
	}
	am.mu.RLock()
	record, exists := am.users[username]
	if !exists {
		am.mu.RUnlock()
		am.deriveWithoutAccount(password, defaultArgon2Params())
		return nil, ErrUserNotFound
	}
	enabled := record.Enabled
	material := record.Credentials
	fromCluster := record.createdSeq > 0
	var standing *transport.LoginStanding
	if enabled {
		standing = am.standingLocked(username)
	}
	am.mu.RUnlock()

	if !enabled {
		am.deriveWithoutAccount(password, material.Params)
		return nil, ErrUserDisabled
	}

	mask, err := am.recordMask(username, material, fromCluster, clusterKey, clusterKID)
	if err != nil {
		return nil, err
	}

	if verifyUserHook != nil {
		verifyUserHook()
	}
	matches, err := passwordMatches(mask, material, password)
	if err != nil {
		return nil, fmt.Errorf("check the password of user %q: %w", username, err)
	}
	if !matches {
		return nil, ErrBadPassword
	}
	return standing, nil
}

// deriveWithoutAccount does the work of one password check for a login with no
// usable credential (no such user, or a disabled one) and discards the result,
// so the answer takes as long as a wrong password for an enabled account and
// says nothing about which accounts exist. It runs under the caller's
// derivation slot, as the real check does.
func (am *AuthManager) deriveWithoutAccount(password string, params Argon2Params) {
	params = params.withDefaults()
	salt := make([]byte, params.SaltLen)
	if verifyUserHook != nil {
		verifyUserHook()
	}
	// Derive, not argon2 directly, so authscram is the only package that runs Argon2id on a
	// password. A work factor outside the credential window is refused before any work, exactly
	// as it is for a real check of such a record, so there is nothing to equalise and nothing to
	// report: the caller answers the same refusal either way.
	keys, err := authscram.Derive([]byte(password), salt, scramParams(params))
	if err == nil {
		clearKeys(&keys)
	}
}

// sameLogin reports whether a session that logged in to current may go on
// once the record is next. It may when next is the same account (one
// CreatedAt) whose logins have not been ended since (one LoginGeneration),
// or when both are first-start root accounts: a new member's own meeting the
// cluster's. A re-created account has a new CreatedAt and is not a first-start
// account, so it never passes; nor does a disable undone before this member
// saw it, which moved the generation.
func sameLogin(current, next *UserRecord) bool {
	// A row of a cluster's table names its account by the commit that created
	// it (created_seq, ring user store spec 4.1 F17): a drop and a re-create
	// seen in one install keep no session even with the proposer's clock
	// giving both the same created time.
	if current.createdSeq != 0 || next.createdSeq != 0 {
		return current.createdSeq == next.createdSeq && current.LoginGeneration == next.LoginGeneration
	}
	if !current.CreatedAt.Equal(next.CreatedAt) {
		return current.FirstStart && next.FirstStart
	}
	return current.LoginGeneration == next.LoginGeneration
}

// SetPassword replaces a user's password material under the writer lock,
// moves the user's login generation so open sessions end, and persists. It is
// the `--reset-password` path.
func (am *AuthManager) SetPassword(username, password string) error {
	if err := am.refuseInCluster("set password"); err != nil {
		return err
	}
	key := am.keyring.Current()
	if len(key.Bytes) == 0 {
		return errors.New("set password: no password pepper key loaded")
	}
	material, err := am.deriveStored(fmt.Sprintf("set password for %q", username), password, pepperMasker(PepperForKey(key, am.deploymentID)), key.ID)
	if err != nil {
		return err
	}

	am.mu.Lock()
	defer am.mu.Unlock()
	record, ok := am.users[username]
	if !ok {
		return fmt.Errorf("set password for %q: %w", username, ErrUserNotFound)
	}
	record.Credentials = material
	record.PasswordChangedAt = time.Now().UTC()
	record.LoginGeneration++
	am.revokeLoginsLocked(username)
	return nil
}

// DefaultArgon2Params returns the work factor every credential is derived at, the clients' and
// the server's alike (one work factor, so an unknown name's challenge cannot be told from a real
// account's).
func DefaultArgon2Params() Argon2Params {
	return defaultArgon2Params()
}

// NewCredential derives a SCRAM-Argon2id credential from a plaintext password with a fresh random
// salt: StoredKey and ServerKey, unmasked, with no mask nonce. It is the client-side
// user-creation path: the caller sends only the returned material, never the password, and the
// node that receives it masks the keys.
func NewCredential(password string, params Argon2Params) (CredentialMaterial, error) {
	salted, err := ringCredential(password, params)
	if err != nil {
		return CredentialMaterial{}, err
	}
	defer clear(salted.StoredKey)
	defer clear(salted.ServerKey)
	return ringCredentialMaterial(salted), nil
}

// copyRecordLocked copies a user record so callers work outside the manager lock. Caller holds
// am.mu.
func copyRecordLocked(record *UserRecord) *UserRecord {
	return &UserRecord{
		Username:          record.Username,
		Roles:             append([]Grant(nil), record.Roles...),
		Credentials:       record.Credentials,
		Enabled:           record.Enabled,
		CreatedAt:         record.CreatedAt,
		PasswordChangedAt: record.PasswordChangedAt,
		LoginGeneration:   record.LoginGeneration,
		FirstStart:        record.FirstStart,
		createdSeq:        record.createdSeq,
		changedSeq:        record.changedSeq,
	}
}

// updateMetricsLocked publishes the user store's version gauge. Caller holds am.mu.
func (am *AuthManager) updateMetricsLocked() {
	authConfigVersion.Set(float64(am.version))
}

// NodeUser is the username a node presents when authenticating to a peer.
// A node authenticates with the cluster token rather than a user password:
// the token is already present on every node and is exactly the credential
// that authorises cluster membership.
const NodeUser = authrules.NodeUser
