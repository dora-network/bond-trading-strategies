package http

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/dora-network/bond-trading-strategies/authctx"
	"github.com/dora-network/bond-trading-strategies/internal/agent/secrets"
	"github.com/jackc/pgx/v5"
)

// keyCreator is the DORA client capability the provisioner needs;
// satisfied by *liveDORAClient and faked in tests.
type keyCreator interface {
	CreateAPIKey(ctx context.Context) (string, error)
}

// keyStore persists sealed DORA API keys per user; satisfied by
// *users.Store (internal/agent/users) and faked in tests.
type keyStore interface {
	GetEncryptedKey(ctx context.Context, userID string) ([]byte, error)
	EnsureKey(ctx context.Context, userID, tenantID string, sealedKey []byte) error
}

// doraKeyProvisioner implements KeyProvisioner: it resolves the user's
// stored DORA API key from agent.users (sealed at rest with the service
// ENCRYPTION_KEY) or provisions a new one via POST /v1/user/apikey.
type doraKeyProvisioner struct {
	client keyCreator
	store  keyStore
	sealer *secrets.Sealer
}

// NewKeyProvisioner wires a KeyProvisioner from the DORA client, the
// sealed-key store, and the service sealer.
func NewKeyProvisioner(client keyCreator, store keyStore, sealer *secrets.Sealer) KeyProvisioner {
	return &doraKeyProvisioner{client: client, store: store, sealer: sealer}
}

func (p *doraKeyProvisioner) StoredKey(ctx context.Context, userID string) (string, bool, error) {
	sealed, err := p.store.GetEncryptedKey(ctx, userID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", false, nil
		}
		return "", false, err
	}
	if len(sealed) == 0 {
		return "", false, nil
	}
	plain, err := p.sealer.Open(sealed)
	if err != nil {
		return "", false, &APIKeyError{
			Status:  http.StatusInternalServerError,
			Message: fmt.Sprintf("could not decrypt stored API key: %v", err),
		}
	}
	return string(plain), true, nil
}

func (p *doraKeyProvisioner) ProvisionKey(ctx context.Context, userID string) (string, error) {
	key, err := p.client.CreateAPIKey(ctx)
	if err != nil {
		return "", &APIKeyError{
			Status:  http.StatusBadGateway,
			Message: fmt.Sprintf("could not provision DORA API key: %v", err),
		}
	}

	sealed, err := p.sealer.Seal([]byte(key))
	if err != nil {
		return "", &APIKeyError{
			Status:  http.StatusInternalServerError,
			Message: fmt.Sprintf("could not store API key: %v", err),
		}
	}

	// Tenant precedence was resolved by requireAuth before this call:
	// header value when the client claimed one, else the DORA record.
	tenantID := ""
	if info, ok := authctx.AuthInfoFromContext(ctx); ok {
		tenantID = info.TenantID
	}
	if err := p.store.EnsureKey(ctx, userID, tenantID, sealed); err != nil {
		return "", &APIKeyError{
			Status:  http.StatusInternalServerError,
			Message: fmt.Sprintf("could not store API key: %v", err),
		}
	}
	return key, nil
}
