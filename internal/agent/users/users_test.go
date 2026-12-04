package users_test

import (
	"testing"

	"github.com/dora-network/bond-trading-strategies/internal/agent/agenttest"
	"github.com/dora-network/bond-trading-strategies/internal/agent/users"
)

const (
	testUserID = "11111111-1111-4111-8111-111111111111"
	// testUserIDInsert is a dedicated UUID so the EnsureKey insert-arm
	// test owns a row that no other test in the package has inserted.
	// agenttest.StartPostgres reuses one database across the package
	// run, so sharing testUserID would make EnsureKey take the conflict
	// path instead of the insert path.
	testUserIDInsert = "22222222-2222-4222-8222-222222222222"
)

func TestEnsure_InsertsNewUser(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	ctx := t.Context()
	s, err := users.New(ctx, pool)
	if err != nil {
		t.Fatalf("users.New: %v", err)
	}
	if err := s.Ensure(ctx, testUserID, "tenant-A", []string{"TRADER"}); err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	var got string
	if err := pool.QueryRow(ctx, `select tenant_id from agent.users where dora_user_id = $1`, testUserID).Scan(&got); err != nil {
		t.Fatalf("select: %v", err)
	}
	if got != "tenant-A" {
		t.Errorf("tenant_id: want tenant-A, got %q", got)
	}
}

func TestEnsure_UpdatesRolesOnConflict(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	ctx := t.Context()
	s, _ := users.New(ctx, pool)
	if err := s.Ensure(ctx, testUserID, "tenant-A", []string{"TRADER"}); err != nil {
		t.Fatalf("first Ensure: %v", err)
	}
	if err := s.Ensure(ctx, testUserID, "tenant-A", []string{"TRADER", "ADMIN"}); err != nil {
		t.Fatalf("second Ensure: %v", err)
	}
	var roles []string
	if err := pool.QueryRow(ctx, `select roles from agent.users where dora_user_id = $1`, testUserID).Scan(&roles); err != nil {
		t.Fatalf("select: %v", err)
	}
	if len(roles) != 2 || roles[0] != "TRADER" || roles[1] != "ADMIN" {
		t.Errorf("roles after update: want [TRADER ADMIN], got %v", roles)
	}
}

func TestStoreKey_RoundTrip(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	ctx := t.Context()
	s, _ := users.New(ctx, pool)
	if err := s.Ensure(ctx, testUserID, "tenant-A", []string{"TRADER"}); err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	key := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	if err := s.StoreKey(ctx, testUserID, key); err != nil {
		t.Fatalf("StoreKey: %v", err)
	}
	got, err := s.GetEncryptedKey(ctx, testUserID)
	if err != nil {
		t.Fatalf("GetEncryptedKey: %v", err)
	}
	if string(got) != string(key) {
		t.Errorf("key round-trip: want %v, got %v", key, got)
	}
}

func TestEnsure_RejectsEmptyUserID(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	s, _ := users.New(t.Context(), pool)
	err := s.Ensure(t.Context(), "", "tenant-A", []string{"TRADER"})
	if err == nil {
		t.Fatal("want error for empty DoraUserID")
	}
}

func TestNew_RejectsNilPool(t *testing.T) {
	_, err := users.New(t.Context(), nil)
	if err == nil {
		t.Fatal("want error for nil pool")
	}
}

func TestEnsureKey_InsertsNewUserWithKey(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	ctx := t.Context()
	s, _ := users.New(ctx, pool)

	// agenttest reuses one database across the package run and across
	// runs, so clear any leftover row: this test must exercise the
	// insert arm, not the conflict arm.
	if _, err := pool.Exec(ctx,
		`delete from agent.users where dora_user_id = $1`, testUserIDInsert); err != nil {
		t.Fatalf("delete: %v", err)
	}

	sealed := []byte{0x01, 0x02, 0x03}
	if err := s.EnsureKey(ctx, testUserIDInsert, "tenant-A", sealed); err != nil {
		t.Fatalf("EnsureKey: %v", err)
	}

	var gotTenant string
	var gotRoles []string
	var gotKey []byte
	if err := pool.QueryRow(ctx,
		`select tenant_id, roles, api_key from agent.users where dora_user_id = $1`, testUserIDInsert,
	).Scan(&gotTenant, &gotRoles, &gotKey); err != nil {
		t.Fatalf("select: %v", err)
	}
	if gotTenant != "tenant-A" {
		t.Errorf("tenant_id: want tenant-A, got %q", gotTenant)
	}
	if len(gotRoles) != 0 {
		t.Errorf("roles: want empty on freshly inserted row, got %v", gotRoles)
	}
	if string(gotKey) != string(sealed) {
		t.Errorf("api_key: want %v, got %v", sealed, gotKey)
	}
}

func TestEnsureKey_ConflictUpdatesKeyOnly(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	ctx := t.Context()
	s, _ := users.New(ctx, pool)
	if err := s.Ensure(ctx, testUserID, "tenant-A", []string{"TRADER"}); err != nil {
		t.Fatalf("Ensure: %v", err)
	}

	sealed := []byte{0x09}
	if err := s.EnsureKey(ctx, testUserID, "tenant-B", sealed); err != nil {
		t.Fatalf("EnsureKey: %v", err)
	}

	var gotTenant string
	var gotRoles []string
	var gotKey []byte
	if err := pool.QueryRow(ctx,
		`select tenant_id, roles, api_key from agent.users where dora_user_id = $1`, testUserID,
	).Scan(&gotTenant, &gotRoles, &gotKey); err != nil {
		t.Fatalf("select: %v", err)
	}
	if gotTenant != "tenant-A" {
		t.Errorf("tenant_id: want unchanged tenant-A, got %q", gotTenant)
	}
	if len(gotRoles) != 1 || gotRoles[0] != "TRADER" {
		t.Errorf("roles: want unchanged [TRADER], got %v", gotRoles)
	}
	if string(gotKey) != string(sealed) {
		t.Errorf("api_key: want %v, got %v", sealed, gotKey)
	}
}

func TestEnsureKey_RejectsEmptyUserID(t *testing.T) {
	pool := agenttest.StartPostgres(t)
	s, _ := users.New(t.Context(), pool)
	if err := s.EnsureKey(t.Context(), "", "tenant-A", []byte{0x01}); err == nil {
		t.Fatal("want error for empty DoraUserID")
	}
}
