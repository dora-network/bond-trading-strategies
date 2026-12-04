package http

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/dora-network/bond-trading-strategies/authctx"
	"github.com/dora-network/bond-trading-strategies/internal/agent/secrets"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeKeyCreator struct {
	key   string
	err   error
	calls int
}

func (f *fakeKeyCreator) CreateAPIKey(context.Context) (string, error) {
	f.calls++
	return f.key, f.err
}

type fakeKeyStore struct {
	sealed      map[string][]byte
	getErr      error
	ensureErr   error
	ensureCalls int
	lastSealed  []byte
	lastTenant  string
}

func (f *fakeKeyStore) GetEncryptedKey(_ context.Context, userID string) ([]byte, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.sealed[userID], nil
}

func (f *fakeKeyStore) EnsureKey(_ context.Context, _, tenantID string, sealedKey []byte) error {
	f.ensureCalls++
	f.lastSealed = sealedKey
	f.lastTenant = tenantID
	return f.ensureErr
}

func testSealer() *secrets.Sealer {
	return secrets.NewSealer(make([]byte, 32))
}

func TestDoraKeyProvisioner_StoredKeyRoundTrip(t *testing.T) {
	t.Parallel()

	sealer := testSealer()
	sealed, err := sealer.Seal([]byte("valid-key"))
	require.NoError(t, err)

	p := NewKeyProvisioner(&fakeKeyCreator{}, &fakeKeyStore{sealed: map[string][]byte{"user-1": sealed}}, sealer)

	key, found, err := p.StoredKey(t.Context(), "user-1")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "valid-key", key)
}

func TestDoraKeyProvisioner_StoredKeyNotFound(t *testing.T) {
	t.Parallel()

	p := NewKeyProvisioner(&fakeKeyCreator{}, &fakeKeyStore{sealed: map[string][]byte{}}, testSealer())

	_, found, err := p.StoredKey(t.Context(), "user-1")
	require.NoError(t, err)
	assert.False(t, found)
}

func TestDoraKeyProvisioner_StoredKeyUnsealError(t *testing.T) {
	t.Parallel()

	store := &fakeKeyStore{sealed: map[string][]byte{"user-1": []byte("garbage")}}
	p := NewKeyProvisioner(&fakeKeyCreator{}, store, testSealer())

	_, _, err := p.StoredKey(t.Context(), "user-1")
	require.Error(t, err)
	var apiErr *APIKeyError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, http.StatusInternalServerError, apiErr.Status)
	assert.Contains(t, apiErr.Message, "could not decrypt stored API key")
}

func TestDoraKeyProvisioner_ProvisionKeySealsAndPersists(t *testing.T) {
	t.Parallel()

	store := &fakeKeyStore{}
	sealer := testSealer()
	p := NewKeyProvisioner(&fakeKeyCreator{key: "fresh-key"}, store, sealer)

	key, err := p.ProvisionKey(t.Context(), "user-1")
	require.NoError(t, err)
	assert.Equal(t, "fresh-key", key)
	assert.Equal(t, 1, store.ensureCalls)
	// No AuthInfo in ctx means no tenant; EnsureKey must still receive a
	// value that satisfies the not-null tenant_id column.
	assert.Empty(t, store.lastTenant)
}

func TestDoraKeyProvisioner_ProvisionKeyCreateErrorIs502(t *testing.T) {
	t.Parallel()

	p := NewKeyProvisioner(&fakeKeyCreator{err: errors.New("upstream down")}, &fakeKeyStore{}, testSealer())

	_, err := p.ProvisionKey(t.Context(), "user-1")
	require.Error(t, err)
	var apiErr *APIKeyError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, http.StatusBadGateway, apiErr.Status)
	assert.Contains(t, apiErr.Message, "could not provision DORA API key")
}

func TestDoraKeyProvisioner_ProvisionKeyPersistErrorIs500(t *testing.T) {
	t.Parallel()

	p := NewKeyProvisioner(&fakeKeyCreator{key: "fresh-key"}, &fakeKeyStore{ensureErr: errors.New("db write failed")}, testSealer())

	_, err := p.ProvisionKey(t.Context(), "user-1")
	require.Error(t, err)
	var apiErr *APIKeyError
	require.True(t, errors.As(err, &apiErr))
	assert.Equal(t, http.StatusInternalServerError, apiErr.Status)
	assert.Contains(t, apiErr.Message, "could not store API key")
}

// A missing agent.users row surfaces as pgx.ErrNoRows, which means "no key
// stored yet" rather than a failure.
func TestDoraKeyProvisioner_StoredKeyNoRowsIsNotFound(t *testing.T) {
	t.Parallel()

	store := &fakeKeyStore{getErr: pgx.ErrNoRows}
	p := NewKeyProvisioner(&fakeKeyCreator{}, store, testSealer())

	_, found, err := p.StoredKey(t.Context(), "user-1")
	require.NoError(t, err)
	assert.False(t, found)
}

// A store failure that is not ErrNoRows is a real error and must not be
// mistaken for "no key stored".
func TestDoraKeyProvisioner_StoredKeyStoreErrorPropagates(t *testing.T) {
	t.Parallel()

	store := &fakeKeyStore{getErr: errors.New("db down")}
	p := NewKeyProvisioner(&fakeKeyCreator{}, store, testSealer())

	_, found, err := p.StoredKey(t.Context(), "user-1")
	require.Error(t, err)
	assert.False(t, found)
	assert.ErrorIs(t, err, store.getErr)
}

// The key must be sealed before it reaches the store, and the tenant id
// resolved by requireAuth must be persisted alongside it.
func TestDoraKeyProvisioner_ProvisionKeyPersistsSealedKeyAndTenant(t *testing.T) {
	t.Parallel()

	store := &fakeKeyStore{}
	sealer := testSealer()
	p := NewKeyProvisioner(&fakeKeyCreator{key: "fresh-key"}, store, sealer)

	ctx := authctx.WithAuthInfo(t.Context(), authctx.AuthInfo{TenantID: "tenant-1"})
	key, err := p.ProvisionKey(ctx, "user-1")
	require.NoError(t, err)
	assert.Equal(t, "fresh-key", key)

	assert.NotEqual(t, []byte("fresh-key"), store.lastSealed, "the key must be sealed before it is persisted")
	opened, err := sealer.Open(store.lastSealed)
	require.NoError(t, err)
	assert.Equal(t, "fresh-key", string(opened))
	assert.Equal(t, "tenant-1", store.lastTenant)
}
