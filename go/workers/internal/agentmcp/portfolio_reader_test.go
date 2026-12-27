package agentmcp

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/solana-foundation/solana-go/v2"

	"github.com/loyal-labs/loyal-yield-routing/go/workers/internal/agentkms"
	"github.com/loyal-labs/loyal-yield-routing/go/workers/internal/chain"
	"github.com/loyal-labs/loyal-yield-routing/go/workers/internal/programs/squads"
)

const testUSDC = uint64(1_000_000)

// stablecoinRPC serves each owner's USDC balance. Owners in down answer with
// an RPC error, as a rate-limited or lagging node does.
func stablecoinRPC(t *testing.T, balances map[solana.PublicKey]uint64, down ...solana.PublicKey) *chain.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage   `json:"id"`
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reply := map[string]any{"jsonrpc": "2.0", "id": req.ID}
		switch req.Method {
		case "getMultipleAccounts":
			reply["result"] = map[string]any{"context": map[string]any{"slot": 100}, "value": []any{nil}}
		case "getTokenAccountsByOwner":
			var owner solana.PublicKey
			var filter struct {
				ProgramID solana.PublicKey `json:"programId"`
			}
			if json.Unmarshal(req.Params[0], &owner) != nil || json.Unmarshal(req.Params[1], &filter) != nil {
				http.Error(w, "bad params", http.StatusBadRequest)
				return
			}
			for _, key := range down {
				if key == owner {
					reply["error"] = map[string]any{"code": -32005, "message": "node is behind"}
				}
			}
			value := []any{}
			if amount := balances[owner]; amount > 0 && filter.ProgramID == tokenProgramID {
				data := make([]byte, 165)
				copy(data, mainnetUSDCMint[:])
				copy(data[32:], owner[:])
				binary.LittleEndian.PutUint64(data[64:], amount)
				data[108] = 1
				value = append(value, map[string]any{"pubkey": mainnetUSDCMint, "account": map[string]any{
					"lamports": 2_039_280, "owner": tokenProgramID, "executable": false, "rentEpoch": 0,
					"data": []string{base64.StdEncoding.EncodeToString(data), "base64"},
				}})
			}
			if reply["error"] == nil {
				reply["result"] = map[string]any{"context": map[string]any{"slot": 100}, "value": value}
			}
		default:
			http.Error(w, "unexpected method "+req.Method, http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(reply)
	}))
	t.Cleanup(server.Close)
	client, err := chain.New(server.URL, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// Opt-in, disposable local Postgres only. Never point this at a shared database.
func earnPortfolioTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("BRIDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set BRIDGE_TEST_DATABASE_URL to a disposable local database")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "127.0.0.1" || !strings.HasPrefix(cfg.Database, "bridge_test") {
		t.Fatal("requires a disposable local bridge_test database")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DROP SCHEMA IF EXISTS loyal_yield CASCADE`)
		pool.Close()
	})
	if _, err := pool.Exec(context.Background(), `
DROP SCHEMA IF EXISTS loyal_yield CASCADE;
CREATE SCHEMA loyal_yield;
CREATE TYPE loyal_yield.yield_position_status AS ENUM ('active', 'closed');
CREATE TABLE loyal_yield.managed_vaults (
    id BIGSERIAL PRIMARY KEY, settings TEXT NOT NULL, vault_index SMALLINT NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE, last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE loyal_yield.vault_position_snapshots (
    id BIGSERIAL PRIMARY KEY, vault_id BIGINT NOT NULL REFERENCES loyal_yield.managed_vaults(id),
    is_current BOOLEAN NOT NULL DEFAULT TRUE
);
CREATE TABLE loyal_yield.vault_reserve_positions_current (
    vault_id BIGINT NOT NULL REFERENCES loyal_yield.managed_vaults(id), reserve TEXT NOT NULL,
    amount_raw BIGINT NOT NULL, planning_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (vault_id, reserve)
);
CREATE TABLE loyal_yield.user_yield_positions (
    id BIGSERIAL PRIMARY KEY, settings TEXT NOT NULL, vault_index SMALLINT NOT NULL,
    status loyal_yield.yield_position_status NOT NULL DEFAULT 'active',
    principal_amount_raw BIGINT NOT NULL, current_amount_raw BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE loyal_yield.earn_apy_hourly_snapshots (
    id BIGSERIAL PRIMARY KEY, sample_hour TIMESTAMPTZ NOT NULL, loyal_apy_bps BIGINT NOT NULL
);`); err != nil {
		t.Fatal(err)
	}
	return pool
}

func testVault(t *testing.T, settings solana.PublicKey, index uint8) solana.PublicKey {
	t.Helper()
	key, _, err := squads.SmartAccountAddress(settings, index)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestAccountOverviewEarnBalanceDB(t *testing.T) {
	const redeemable = `{"amount_semantics":"redeemable_liquidity_amount"}`
	const collateral = `{"amount_semantics":"kamino_obligation_collateral_deposited_amount"}`
	for _, tc := range []struct {
		name            string
		observed        bool
		reserve         uint64
		metadata        string
		idle            uint64
		wantUSDC        float64
		wantUnavailable bool
	}{
		{name: "deployed balance comes from the observer, not the position", observed: true, reserve: 1108 * testUSDC, metadata: redeemable, wantUSDC: 1108},
		{name: "funds idle between rebalance legs count once", observed: true, idle: 1000 * testUSDC, wantUSDC: 1000},
		{name: "an observed vault with nothing left is empty", observed: true, wantUSDC: 0},
		{name: "a vault the observer has not read is unknown", wantUnavailable: true},
		{name: "collateral units are not dollars", observed: true, reserve: 900 * testUSDC, metadata: collateral, wantUnavailable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := earnPortfolioTestPool(t)
			ctx := context.Background()
			settings := solana.NewWallet().PublicKey()
			var vaultID int64
			if err := pool.QueryRow(ctx, `INSERT INTO loyal_yield.managed_vaults (settings, vault_index) VALUES ($1, 1) RETURNING id`, settings.String()).Scan(&vaultID); err != nil {
				t.Fatal(err)
			}
			// The stored position still carries the last deposit's $1,000.
			if _, err := pool.Exec(ctx, `INSERT INTO loyal_yield.user_yield_positions (settings, vault_index, principal_amount_raw, current_amount_raw) VALUES ($1, 1, $2, $2)`, settings.String(), int64(1000*testUSDC)); err != nil {
				t.Fatal(err)
			}
			if tc.observed {
				if _, err := pool.Exec(ctx, `INSERT INTO loyal_yield.vault_position_snapshots (vault_id) VALUES ($1)`, vaultID); err != nil {
					t.Fatal(err)
				}
			}
			if tc.reserve > 0 {
				if _, err := pool.Exec(ctx, `INSERT INTO loyal_yield.vault_reserve_positions_current (vault_id, reserve, amount_raw, planning_metadata) VALUES ($1, 'reserve', $2, $3)`, vaultID, int64(tc.reserve), tc.metadata); err != nil {
					t.Fatal(err)
				}
			}
			reader := &LivePortfolioReader{YieldDB: pool, Chain: stablecoinRPC(t, map[solana.PublicKey]uint64{testVault(t, settings, 1): tc.idle})}
			overview, err := reader.AccountOverview(ctx, "wallet", settings.String())
			if err != nil {
				t.Fatal(err)
			}
			earn := overview.Vaults[1]
			if tc.wantUnavailable {
				if earn.Status != "unavailable" || len(overview.Warnings) == 0 {
					t.Fatalf("unknown Earn balance reported as known: %+v warnings=%v", earn, overview.Warnings)
				}
				return
			}
			if earn.Status != "active" || earn.UsdcBalance != tc.wantUSDC || overview.TotalUsdcEquivalent != tc.wantUSDC {
				t.Fatalf("Earn = %+v total = %.2f, want $%.2f", earn, overview.TotalUsdcEquivalent, tc.wantUSDC)
			}
		})
	}
}

func TestAccountOverviewFailedCashReadIsNotZero(t *testing.T) {
	settings := solana.NewWallet().PublicKey()
	cash := testVault(t, settings, 0)
	reader := &LivePortfolioReader{Chain: stablecoinRPC(t, map[solana.PublicKey]uint64{cash: 500 * testUSDC}, cash)}
	overview, err := reader.AccountOverview(context.Background(), "wallet", settings.String())
	if err != nil {
		t.Fatal(err)
	}
	if overview.Vaults[0].Status != "unavailable" || !strings.Contains(strings.Join(overview.Warnings, " "), "Cash") {
		t.Fatalf("failed Cash read reported as known: %+v warnings=%v", overview.Vaults[0], overview.Warnings)
	}
}

func TestMoveInternalDoesNotCallAnUnreadBalanceInsufficient(t *testing.T) {
	ctx := context.Background()
	wallet, settings := solana.NewWallet().PublicKey(), solana.NewWallet().PublicKey()
	cash := testVault(t, settings, 0)
	broadcaster := &stubBroadcaster{}
	svc, err := NewService(Config{
		IssuerURL: "https://mcp.askloyal.com", ResourceURL: "https://mcp.askloyal.com/mcp", AppOrigin: "https://app.askloyal.com",
		TokenSealer: newTestTokenSealer([]byte("unread-balance-check-key-32bytes")), GateMode: GateModeOpen, Store: NewMemoryStore(),
		Portfolio: &LivePortfolioReader{Chain: stablecoinRPC(t, map[solana.PublicKey]uint64{cash: 500 * testUSDC}, cash)},
		CoSigner:  agentkms.NewLocalEd25519Signer("alias/agent-cosigner-active", nil), Broadcaster: broadcaster,
	})
	if err != nil {
		t.Fatal(err)
	}
	key, err := svc.CreateAPIKeyForUser(ctx, wallet.String(), settings.String(), CreateAPIKeyRequest{Name: "ChatGPT", Assistant: "chatgpt", Scopes: []string{ScopeRead, ScopeInternalWrite}})
	if err != nil {
		t.Fatal(err)
	}
	prep, err := svc.PrepareInternalMovesPolicySetup(ctx, wallet.String(), settings.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ConfirmPoliciesActivated(ctx, wallet.String(), []string{prep.Policies[0].PolicyPDA, prep.Policies[1].PolicyPDA}, "5xPolicySig"); err != nil {
		t.Fatal(err)
	}
	args := map[string]any{"mode": "execute", "from_account": "cash", "to_account": "earn", "amount": "50", "idempotency_key": "unread"}
	_, out := callMCPTool(t, svc.Handler(), key.PlainKey, "move_internal", args)
	result, _ := json.Marshal(out["result"])
	if out["result"].(map[string]any)["isError"] != true || !strings.Contains(string(result), "source_balance_unavailable") {
		t.Fatalf("execute on an unread balance = %s", result)
	}
	if len(broadcaster.wires) != 0 {
		t.Fatalf("broadcast %d transactions on an unread balance", len(broadcaster.wires))
	}
}
