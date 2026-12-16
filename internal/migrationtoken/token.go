// Package migrationtoken implements the opaque kmt1 sandbox migration token.
package migrationtoken

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/kuasar-sandbox/accelerator/pkg/secret"
	"github.com/kuasar-sandbox/orchestrator/internal/keys"
	"github.com/kuasar-sandbox/orchestrator/internal/livesource"
	"github.com/kuasar-sandbox/orchestrator/internal/manifestkey"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/orchestrator/internal/workspace"
)

const (
	wirePrefix      = "kmt1."
	kdfDomain       = "kuasar-migration-token-v1"
	nonceSize       = 12
	secretHexLength = sha256.Size * 2

	// MaxWireSize is the maximum complete kmt1 wire representation, including
	// the kmt1. prefix and base64url envelope.
	MaxWireSize = 512 * 1024
)

var (
	// ErrMalformedToken identifies an invalid kmt1 envelope or plaintext JSON.
	ErrMalformedToken = errors.New("migrationtoken: malformed token")
	// ErrAuthentication identifies a token whose GCM authentication failed.
	ErrAuthentication = errors.New("migrationtoken: authentication failed")
	// ErrInvalidPayload identifies a structurally or semantically invalid payload.
	ErrInvalidPayload = errors.New("migrationtoken: invalid payload")
	// ErrCredentialMismatch identifies tenant key material that does not match the
	// fingerprints carried by an otherwise authenticated payload.
	ErrCredentialMismatch = errors.New("migrationtoken: credential mismatch")
	// ErrIncompatible identifies a valid token that does not match target-owned
	// profile, template, runtime, resume source, or stable-ID state.
	ErrIncompatible = errors.New("migrationtoken: incompatible target")
	// ErrInvalidKeyMaterial identifies invalid tenant root material supplied by the
	// trusted caller. Errors never include the supplied material.
	ErrInvalidKeyMaterial = errors.New("migrationtoken: invalid key material")
	// ErrTokenTooLarge identifies a complete kmt1 wire representation that exceeds
	// MaxWireSize.
	ErrTokenTooLarge = errors.New("migrationtoken: token too large")
)

// KeyMaterial is the paired tenant credential material used to protect and
// authorize a migration token. Only fingerprints, never these raw roots, enter
// the encrypted payload. APISecret remains canonical hex; ManifestKey may also
// be an opaque Secret plugin reference resolved at the token-use boundary.
type KeyMaterial struct {
	APISecret   string
	ManifestKey string
}

// MigrationTokenPayloadV1 is the shared kmt1 plaintext envelope. Version selects the admission rules.
type MigrationTokenPayloadV1 struct {
	Version         uint16                   `json:"v"`
	WorkspaceStatus []workspace.FrozenStatus `json:"workspaceStatus,omitempty"`

	LiveSource    *livesource.Source `json:"liveSource,omitempty"`
	NodeSandboxID string             `json:"nodeSandboxID"`
	StableID      string             `json:"stableID"`

	APISecretFingerprint   string `json:"apiSecretFingerprint"`
	ManifestKeyFingerprint string `json:"manifestKeyFingerprint"`

	TemplateID       string                 `json:"templateID"`
	Profile          string                 `json:"profile"`
	RuntimeDigest    string                 `json:"runtimeDigest"`
	ResumeSourceKind types.ResumeSourceKind `json:"resumeSourceKind"`
	ResumeSourceRef  string                 `json:"resumeSourceRef"`
	ResumeSandboxRef string                 `json:"resumeSandboxRef"`

	Env      map[string]string `json:"env,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`

	CreatedUnix     int64  `json:"createdUnix"`
	DeadlineUnix    int64  `json:"deadlineUnix"`
	IdleTimeout     *int64 `json:"idleTimeout,omitempty"`
	AutoPauseMemory bool   `json:"autoPauseMemory"`
	AutoReset       bool   `json:"autoReset,omitempty"`

	ServiceSecret      string `json:"serviceSecret"`
	EnvdAccessToken    string `json:"envdAccessToken"`
	TrafficAccessToken string `json:"trafficAccessToken"`
	ForwardAccessToken string `json:"forwardAccessToken"`
}

// Expectations contains target-owned state that, when present, must match a
// decrypted token. Empty fields are not target constraints.
type Expectations struct {
	StableID      string
	TemplateID    string
	Profile       types.Profile
	RuntimeDigest string
	ResumeSource  types.ResumeSource
}

// Seal validates payload and key ownership, then encrypts a fresh kmt1 token
// using a cryptographically random 12-byte AES-GCM nonce.
func Seal(material KeyMaterial, payload MigrationTokenPayloadV1) (string, error) {
	return SealContext(context.Background(), material, payload)
}

// SealContext is Seal with cancellation for ManifestKey resolution.
func SealContext(ctx context.Context, material KeyMaterial, payload MigrationTokenPayloadV1) (string, error) {
	return sealContext(ctx, rand.Reader, material, payload)
}

func seal(random io.Reader, material KeyMaterial, payload MigrationTokenPayloadV1) (string, error) {
	return sealContext(context.Background(), random, material, payload)
}

func sealContext(ctx context.Context, random io.Reader, material KeyMaterial, payload MigrationTokenPayloadV1) (string, error) {
	key, apiFingerprint, manifestFingerprint, err := deriveMaterialContext(ctx, material)
	if err != nil {
		return "", err
	}
	defer clear(key)
	if err := validatePayload(payload); err != nil {
		return "", err
	}
	if !equalHexDigest(payload.APISecretFingerprint, apiFingerprint) ||
		!equalHexDigest(payload.ManifestKeyFingerprint, manifestFingerprint) {
		return "", ErrCredentialMismatch
	}

	plaintext, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("%w: cannot encode JSON", ErrInvalidPayload)
	}
	return sealEnvelope(random, wirePrefix, key, plaintext, nil)
}

func sealEnvelope(random io.Reader, prefix string, key, plaintext, aad []byte) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", ErrInvalidKeyMaterial
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", ErrInvalidKeyMaterial
	}
	nonce := make([]byte, nonceSize)
	if _, err := io.ReadFull(random, nonce); err != nil {
		return "", fmt.Errorf("migrationtoken: generate nonce: %w", err)
	}
	sealed := gcm.Seal(nil, nonce, plaintext, aad)
	wire := make([]byte, 0, len(nonce)+len(sealed))
	wire = append(wire, nonce...)
	wire = append(wire, sealed...)
	token := prefix + base64.RawURLEncoding.EncodeToString(wire)
	if len(token) > MaxWireSize {
		return "", ErrTokenTooLarge
	}
	return token, nil
}

// Open authenticates and decrypts token, strictly parses and validates its
// payload, and verifies both tenant fingerprints against material.
func Open(material KeyMaterial, token string) (MigrationTokenPayloadV1, error) {
	return OpenContext(context.Background(), material, token)
}

// OpenContext is Open with cancellation for ManifestKey resolution.
func OpenContext(ctx context.Context, material KeyMaterial, token string) (MigrationTokenPayloadV1, error) {
	var zero MigrationTokenPayloadV1
	key, apiFingerprint, manifestFingerprint, err := deriveMaterialContext(ctx, material)
	if err != nil {
		return zero, err
	}
	defer clear(key)

	plaintext, err := openEnvelope(token, wirePrefix, key, nil)
	if err != nil {
		return zero, err
	}
	payload, err := parsePayload(plaintext)
	if err != nil {
		return zero, err
	}
	if err := validatePayload(payload); err != nil {
		return zero, err
	}
	if !equalHexDigest(payload.APISecretFingerprint, apiFingerprint) ||
		!equalHexDigest(payload.ManifestKeyFingerprint, manifestFingerprint) {
		return zero, ErrCredentialMismatch
	}
	return payload, nil
}

func openEnvelope(token, prefix string, key, aad []byte) ([]byte, error) {
	encoded, ok := strings.CutPrefix(token, prefix)
	if !ok || encoded == "" {
		return nil, ErrMalformedToken
	}
	if len(token) > MaxWireSize {
		return nil, ErrTokenTooLarge
	}
	wire, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || base64.RawURLEncoding.EncodeToString(wire) != encoded {
		return nil, ErrMalformedToken
	}
	if len(wire) < nonceSize+16 {
		return nil, ErrMalformedToken
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, ErrInvalidKeyMaterial
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, ErrInvalidKeyMaterial
	}
	plaintext, err := gcm.Open(nil, wire[:nonceSize], wire[nonceSize:], aad)
	if err != nil {
		return nil, ErrAuthentication
	}
	return plaintext, nil
}

// ValidateExpectations compares an already authenticated payload with trusted
// target-owned compatibility constraints.
func ValidateExpectations(payload MigrationTokenPayloadV1, expected Expectations) error {
	if expected.StableID != "" && payload.StableID != expected.StableID {
		return fmt.Errorf("%w: stable ID", ErrIncompatible)
	}
	if expected.TemplateID != "" && payload.TemplateID != expected.TemplateID {
		return fmt.Errorf("%w: template", ErrIncompatible)
	}
	if expected.Profile != "" && payload.Profile != string(expected.Profile) {
		return fmt.Errorf("%w: profile", ErrIncompatible)
	}
	if expected.RuntimeDigest != "" && payload.RuntimeDigest != expected.RuntimeDigest {
		return fmt.Errorf("%w: runtime", ErrIncompatible)
	}
	if !expected.ResumeSource.Empty() &&
		(payload.ResumeSourceKind != expected.ResumeSource.Kind || payload.ResumeSourceRef != expected.ResumeSource.Ref || payload.ResumeSandboxRef != expected.ResumeSource.SandboxRef) {
		return fmt.Errorf("%w: resume source", ErrIncompatible)
	}
	return nil
}

func validatePayload(payload MigrationTokenPayloadV1) error {
	if err := types.ValidateIdleTimeout(payload.IdleTimeout); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPayload, err)
	}
	if payload.Version != 1 && payload.Version != 2 {
		return invalidPayload("version")
	}
	if payload.WorkspaceStatus != nil && (payload.Version != 2 || workspace.ValidateFrozen(payload.WorkspaceStatus) != nil) {
		return invalidPayload("workspace status")
	}
	if !types.ValidLocalSandboxID(payload.NodeSandboxID) {
		return invalidPayload("node sandbox ID")
	}
	if !validRequiredString(payload.StableID) {
		return invalidPayload("stable ID")
	}
	if !validHexDigest(payload.APISecretFingerprint) || !validHexDigest(payload.ManifestKeyFingerprint) {
		return invalidPayload("credential fingerprint")
	}

	profile, err := types.ParseProfile(payload.Profile)
	if err != nil {
		return invalidPayload("profile")
	}
	template, err := types.ParseTemplateID(payload.TemplateID)
	if err != nil || template.Profile != profile {
		return invalidPayload("template")
	}
	if !validHexDigest(payload.RuntimeDigest) {
		return invalidPayload("runtime digest")
	}
	if payload.LiveSource != nil {
		snapshot, sandbox := "", payload.ResumeSourceRef
		if payload.ResumeSourceKind == types.ResumeSourceSnapshot {
			snapshot, sandbox = payload.ResumeSourceRef, payload.ResumeSandboxRef
		} else if payload.ResumeSourceKind != types.ResumeSourceSandbox || payload.ResumeSandboxRef != "" {
			return invalidPayload("Live root")
		}
		if payload.Version != 2 || payload.LiveSource.CheckRoots(snapshot, sandbox, payload.RuntimeDigest) != nil {
			return invalidPayload("Live inventory")
		}
		for name := range payload.LiveSource.WorkspaceIndexes {
			if !slices.ContainsFunc(payload.WorkspaceStatus, func(w workspace.FrozenStatus) bool { return w.Name == name && w.State == "attached" }) {
				return invalidPayload("Live workspace projection")
			}
		}
	} else if template.Live() || !validResumeSource(types.ResumeSource{Kind: payload.ResumeSourceKind, Ref: payload.ResumeSourceRef, SandboxRef: payload.ResumeSandboxRef}) {
		return invalidPayload("resume source")
	}
	if payload.LiveSource == nil && payload.Version == 2 && payload.ResumeSourceKind == types.ResumeSourceSnapshot {
		root, err := types.ParsePortableRef(payload.ResumeSourceRef)
		if err != nil || root.Runtime.IsZero() || root.Runtime.Digest != payload.RuntimeDigest {
			return invalidPayload("snapshot runtime declaration")
		}
	}
	if payload.CreatedUnix <= 0 || payload.DeadlineUnix < 0 {
		return invalidPayload("timestamp")
	}
	if !validStringMap(payload.Env) || !validStringMap(payload.Metadata) {
		return invalidPayload("environment or metadata")
	}
	if !validHexDigest(payload.ServiceSecret) {
		return invalidPayload("service secret")
	}
	if !sandboxcfg.ValidE2BAccessToken(payload.EnvdAccessToken) ||
		!sandboxcfg.ValidE2BAccessToken(payload.TrafficAccessToken) ||
		!validRequiredString(payload.ForwardAccessToken) {
		return invalidPayload("service credential")
	}
	switch profile {
	case types.ProfileE2B:
		if payload.EnvdAccessToken == "" || payload.TrafficAccessToken == "" {
			return invalidPayload("e2b service credential")
		}
	case types.ProfileBare:
		if payload.EnvdAccessToken != "" || payload.TrafficAccessToken != "" {
			return invalidPayload("bare service credential")
		}
	}
	if err := keys.VerifyForwardAccessToken(
		payload.ForwardAccessToken,
		payload.ServiceSecret,
		payload.StableID,
	); err != nil {
		return invalidPayload("forward access token")
	}
	return nil
}

func deriveMaterial(material KeyMaterial) (key []byte, apiFingerprint, manifestFingerprint string, err error) {
	return deriveMaterialContext(context.Background(), material)
}

func deriveMaterialContext(ctx context.Context, material KeyMaterial) (key []byte, apiFingerprint, manifestFingerprint string, err error) {
	apiSecret, ok := decodeCanonicalHex32(material.APISecret)
	if !ok {
		return nil, "", "", ErrInvalidKeyMaterial
	}
	defer clear(apiSecret)
	root, err := resolveManifest(ctx, material.ManifestKey)
	if err != nil {
		return nil, "", "", err
	}
	defer clear(root[:])

	mac := hmac.New(sha256.New, root[:])
	_, _ = mac.Write([]byte(kdfDomain))
	key = mac.Sum(nil)
	apiDigest := sha256.Sum256(apiSecret)
	manifestDigest := sha256.Sum256(root[:])
	return key, hex.EncodeToString(apiDigest[:]), hex.EncodeToString(manifestDigest[:]), nil
}

// Native roots retain the canonical hex contract. Plugin references remain
// opaque until this actual-use boundary; fingerprints and KDFs use raw bytes.
func resolveManifest(ctx context.Context, text string) ([32]byte, error) {
	if !secret.IsReference(text) && !validHexDigest(text) {
		return [32]byte{}, ErrInvalidKeyMaterial
	}
	root, err := manifestkey.Resolve(ctx, text)
	if err != nil {
		return [32]byte{}, fmt.Errorf("%w: %w", ErrInvalidKeyMaterial, err)
	}
	return root, nil
}

func decodeCanonicalHex32(encoded string) ([]byte, bool) {
	if !validHexDigest(encoded) {
		return nil, false
	}
	decoded, err := hex.DecodeString(encoded)
	return decoded, err == nil && len(decoded) == sha256.Size
}

func validHexDigest(value string) bool {
	if len(value) != secretHexLength {
		return false
	}
	for i := range value {
		if c := value[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func equalHexDigest(left, right string) bool {
	return hmac.Equal([]byte(left), []byte(right))
}

func validRequiredString(value string) bool {
	return value != "" && utf8.ValidString(value)
}

func validStringMap(values map[string]string) bool {
	for key, value := range values {
		if !utf8.ValidString(key) || !utf8.ValidString(value) {
			return false
		}
	}
	return true
}

func validResumeSource(source types.ResumeSource) bool {
	if !source.Valid() {
		return false
	}
	if source.Kind == types.ResumeSourceSnapshot && !validResumeSource(types.ResumeSource{Kind: types.ResumeSourceSandbox, Ref: source.SandboxRef}) {
		return false
	}
	ref, err := types.ParsePortableRef(source.Ref)
	if err == nil && source.Kind != types.ResumeSourceSnapshot && !ref.Runtime.IsZero() {
		return false
	}
	if err != nil || ref.Scheme != "file" {
		return err == nil
	}
	switch source.Kind {
	case types.ResumeSourceSandbox:
		return strings.HasSuffix(ref.Path, ".sandbox") || strings.HasSuffix(ref.Path, ".bundle")
	case types.ResumeSourceSnapshot:
		return strings.HasSuffix(ref.Path, ".snapshot") || strings.HasSuffix(ref.Path, ".bundle")
	default:
		return false
	}
}

func invalidPayload(field string) error {
	return fmt.Errorf("%w: %s", ErrInvalidPayload, field)
}
