# eu-west-1 cutover runbook — bond-trading strategy stack

Operator runbook for moving the bond-trading strategy stack (dev → staging → prod)
from us-east-1 to eu-west-1 with native PostgreSQL 18 logical replication.
Parameterize every command with:

```bash
ENV=dev                      # dev | staging | prod
USE1_CLUSTER="dora-${ENV}"
EU_CLUSTER="dora-bond-trading-${ENV}"
```

`USE1_DSN` = us-east-1 bond-trading database URL (source).
`EU_TARGET_DSN` = eu-west-1 fresh target instance URL (created in step 4; NOT the Phase-1 throwaway).

Abort rules: any step marked **STOP** means stop and roll back (section 9). Everything
else is fix-forward.

## 1. Preconditions (per env)

- [ ] tf-infra eu root (`environments/${ENV}-eu`) applied; peering (`peering.tf`) applied.
- [ ] `deploy-eu` CI job green through the Phase-1 verification checklist:
  image in eu ECR, migrate run-task green, eu services stable,
  `price_history` growing in the eu throwaway DB, and a test strategy run
  **places an order via api.dora.co without geofence errors**.
- [ ] `enable_logical_replication = true` applied on the us source (tf-infra).
  The parameter apply **reboots the bond-trading RDS** — brief strategy-service
  blip; schedule off-peak. Dora's own databases are untouched.
- [ ] Deploy freeze announced for `${ENV}` (section 2) with a start time.

## 2. Deploy freeze

No bond-trading-strategies merges or deploys to `${ENV}` from publication (step 3)
until cutover completes. Reason: tern migrations run DDL; DDL is not replicated and
breaks the subscription.

## 3. PK audit (source)

```bash
psql "$USE1_DSN" -f scripts/migration/pk-audit.sql
```

- Zero rows → proceed.
- Any row → **STOP**. Fix first (add a primary key, or
  `ALTER TABLE <schema>.<table> REPLICA IDENTITY FULL;`), re-run until zero rows.

## 4. Publication + subscription

On the us source:

```bash
psql "$USE1_DSN" -c "CREATE PUBLICATION bt_migration FOR ALL TABLES;"
```

Create the FRESH eu target instance (terraform, eu root — distinct from the Phase-1
throwaway DB, which keeps running until cutover). On the target:

```bash
psql "$EU_TARGET_DSN" -c "CREATE SUBSCRIPTION bt_migration CONNECTION '$USE1_DSN' PUBLICATION bt_migration WITH (copy_data = true);"
```

The connection uses the us endpoint over the VPC peering link (5432 ingress already
allowed from the eu VPC CIDR by `aws_security_group_rule.bond_rds_use1_ingress_eu_replication`).

Monitor until initial copy completes and lag ≈ 0:

```bash
psql "$EU_TARGET_DSN" -c "SELECT subname, received_lsn, latest_end_lsn, latest_end_time FROM pg_stat_subscription;"
```

Spot-check row counts per large table match the source. **STOP** if the subscription
reports an error state you cannot clear (drop subscription + publication and restart
this section; safe while us is still live).

## 5. Cutover window (minutes; ordered)

```bash
# 0. Record current desired counts
aws ecs describe-services --cluster "$USE1_CLUSTER" --region us-east-1 \
  --services dora-bond-trading-strategy-${ENV} dora-bond-trading-price-daemon-${ENV} \
  --query 'services[].{name:serviceName,desired:desiredCount}' --output table
aws ecs describe-services --cluster "$EU_CLUSTER" --region eu-west-1 \
  --services dora-bond-trading-strategy-${ENV} dora-bond-trading-price-daemon-${ENV} \
  --query 'services[].{name:serviceName,desired:desiredCount}' --output table

# 1. Stop ALL writers: us services AND the eu Phase-1 services (throwaway DB)
aws ecs update-service --cluster "$USE1_CLUSTER" --region us-east-1 \
  --services dora-bond-trading-strategy-${ENV} dora-bond-trading-price-daemon-${ENV} --desired-count 0
aws ecs update-service --cluster "$EU_CLUSTER" --region eu-west-1 \
  --services dora-bond-trading-strategy-${ENV} dora-bond-trading-price-daemon-${ENV} --desired-count 0
# dev also: mcp-server services in both clusters.

# 2. Confirm replication fully caught up, then drop the subscription
psql "$EU_TARGET_DSN" -c "SELECT latest_end_time FROM pg_stat_subscription;"   # must track now()
psql "$EU_TARGET_DSN" -c "DROP SUBSCRIPTION bt_migration;"

# 3. Rebase sequences (logical replication does not replicate them)
scripts/migration/fix-sequences.sh "$EU_TARGET_DSN"

# 4. Point the eu db-url secret at the target instance
aws secretsmanager put-secret-value --secret-id "dora-bond-trading/${ENV}/database-url" \
  --secret-string "$EU_TARGET_DSN" --region eu-west-1

# 5. Start eu services at the recorded counts
aws ecs update-service --cluster "$EU_CLUSTER" --region eu-west-1 \
  --services dora-bond-trading-strategy-${ENV} dora-bond-trading-price-daemon-${ENV} \
  --desired-count <recorded> --force-new-deployment
```

**STOP** before step 5 if the sequence-fix script fails (everything is still stopped;
fix manually, resume). After step 5, verify within minutes (section 6) — the rollback
window is the verification window.

## 6. Verification

- `/healthz` green via `https://strategy-eu-${ENV}.dora.co` (and dev mcp host).
- Row counts vs source on the largest tables.
- `SELECT max(created_at) FROM price_history;` on eu — continuity across the window.
- A strategy run places an order via api.dora.co with **no geofence error**.

**STOP** → roll back (section 9) if services crashloop, data is missing, or orders fail.

## 7. DNS flip (CRITICAL ordering)

The us-east-1 env root still OWNS `aws_route53_record.bond_trading_strategy`
(`strategy-${ENV}.dora.co`) in the shared `dora.co` zone; the eu root's
`bond_trading_strategy_canonical` record is `count = 0`. One coordinated tf change:

1. Lower the record TTL to 60 in the us root, apply, and let the old TTL expire.
2. In the us root (`environments/${ENV}/bond_trading.tf`): remove/null the
   `aws_route53_record.bond_trading_strategy` resource. Apply the **us root first** —
   the record name must be free before eu creates it.
3. In the eu root (`environments/${ENV}-eu`): flip
   `aws_route53_record.bond_trading_strategy_canonical` count `0 → 1`
   (dev: also `bond_trading_mcp_canonical`). Apply the **eu root second**.
4. Confirm `dig strategy-${ENV}.dora.co` resolves to the eu ALB and the API answers.

## 8. Post-cutover CI

- Remove `continue-on-error: true` from the `deploy-eu` job (bond-trading-strategies PR)
  so eu deploys block CI.
- Before the `strategy-eu-*` hostnames are eventually deleted (decommission), ensure the
  dev mcp task defs' `STRATEGY_BASE_URL` / `MCP_BASE_URL` come from CI pointing at the
  canonical hosts, not the eu-host names.

## 9. Rollback (per env; valid until decommission)

```bash
aws ecs update-service --cluster "$EU_CLUSTER" --region eu-west-1 \
  --services dora-bond-trading-strategy-${ENV} dora-bond-trading-price-daemon-${ENV} --desired-count 0
aws ecs update-service --cluster "$USE1_CLUSTER" --region us-east-1 \
  --services dora-bond-trading-strategy-${ENV} dora-bond-trading-price-daemon-${ENV} \
  --desired-count <recorded>
```

- Restore the eu `database-url` secret to the throwaway value only if eu must serve again.
- DNS: recreate the us record / flip the eu canonical count back to 0 (reverse of section 7).
- Data written to the eu target after cutover is NOT in us — keep the verification window
  tight. The full-runbook rehearsal in dev (run it **twice** if the first pass finds
  rough edges) is what makes this path rare.

## 10. Decommission pointers (post burn-in — default one week after prod cutover)

Remove `bond_trading.tf` from the us envs (the rds module retains a final snapshot for
prod), drop the publication, remove `peering.tf`, collapse CI to the eu deploy path
only, delete the temporary `strategy-eu-*` DNS records. Full procedure lives in the
implementation plan, Task 15.
