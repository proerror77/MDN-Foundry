# Workbench BFF Identity Sessions & Tailscale HTTPS Rollout Guide

MDN Foundry separates **human Workbench authentication** from **machine/agent Bearer authentication**:

- **Agents, CLI, MCP (`/mcp`), A2A (`/a2a`), and stream ingestion (`/ingest/*`)** continue to use stateless EdDSA/RS256/ES256 JWT Bearer tokens (cookie authentication is explicitly rejected on machine endpoints).
- **Human Workbench users** authenticate through a pluggable Identity Provider and receive an opaque, server-persisted **`HttpOnly; SameSite=Strict` BFF session cookie** (`__Host-foundry_wb` on HTTPS, `foundry_wb` on loopback HTTP) stored as a SHA-256 hash in PostgreSQL (`workbench_sessions`), with:
  - Sliding idle TTL (`FOUNDRY_WORKBENCH_SESSION_IDLE_TTL_SECONDS`, default 8h) bounded by an absolute max TTL (`FOUNDRY_WORKBENCH_SESSION_MAX_TTL_SECONDS`, default 7d)
  - Constant-time HMAC CSRF protection (`X-Foundry-CSRF`) plus `Sec-Fetch-Site: cross-site` rejection
  - Zero plaintext tokens in `sessionStorage`
  - Immediate server-side revocation on logout, per-session revocation, and "revoke all other sessions" in **我的身份**
  - Canonical principal mapping (`owner = digest([OAUTH_ISSUER, tenant, subject])`), preserving 100% of `EIGOS_ENFORCE_OWNER_RLS=true`, `roles.json` grants, and markings (`FOLD_VALIDATION`, `SEALED_HOLDOUT`)

---

## 1. Pluggable Identity Provider Architecture

All identity providers implement `WorkbenchIdentityProvider` (`apps/gateway/workbench-identity.ts`) and emit a `WorkbenchIdentityAssertion` into the shared BFF session issuer:

| Provider | Kind | Flow | Status |
| --- | --- | --- | --- |
| **Tailscale** (`headers` / `whois`) | `tailscale` | `direct` (auto-login supported) | Shipped (built-in) |
| **WebAuthn Passkey** | `passkey` | `webauthn` | Reserved adapter contract (`WorkbenchPasskeyProviderAdapter`) |
| **OIDC Auth Code + PKCE** | `oidc_pkce` | `redirect` | Reserved adapter contract (`WorkbenchOidcPkceProviderAdapter`) |
| **OAuth Device Flow** | `device_oauth` | `device_code` | Shipped (upgraded to mint BFF session cookies) |
| **Token Exchange Fallback** | `token` | `token` | Shipped (one-time exchange to BFF cookie; disable via `FOUNDRY_WORKBENCH_TOKEN_FALLBACK=false`) |

Custom `passkey` or `oidc_pkce` adapters can be registered through `HostAppOptions.workbench.identityProviders` without modifying session storage, CSRF middleware, or Workbench session lifecycle code.

---

## 2. Environment Variables (`FOUNDRY_*` / `MDN_FOUNDRY_*` / `EIGOS_*`)

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `PUBLIC_URL` | Yes | — | Must be `https://<host>` for `headers` mode in non-loopback deployments (e.g. `https://monday-control-plane-gcp.tail6046a5.ts.net`). |
| `FOUNDRY_WORKBENCH_TAILSCALE_AUTH` | No | `off` | `off` \| `headers` (Tailscale Serve proxy headers) \| `whois` (Tailscale LocalAPI `tailscaled.sock`). |
| `FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE` | When Tailscale enabled | — | Path to JSON file mapping normalized lowercase Tailscale login -> Foundry principal (`subject` or explicit `owner`). Mutually optional with `FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP`. Wildcards (`*`) are rejected fail-closed. |
| `FOUNDRY_WORKBENCH_TAILSCALE_TENANT` | When map uses `subject` | — | Tenant ID used with `OAUTH_ISSUER` to compute canonical `digest([OAUTH_ISSUER, tenant, subject])` (e.g. `monday-local`). |
| `FOUNDRY_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS` | No | `127.0.0.1,::1` | Comma-separated concrete socket peer IPs allowed to present `Tailscale-User-*` headers (`headers` mode) or `X-Real-IP`/`X-Real-Port` (`whois` mode). Never accepts `0.0.0.0`, `::`, or wildcards. |
| `FOUNDRY_WORKBENCH_TAILSCALE_LOCALAPI_SOCKET` | No | `/var/run/tailscale/tailscaled.sock` | Unix socket path (or loopback HTTP URL for tests) used in `whois` mode. Tagged nodes (`Node.Tags`) are rejected fail-closed. |
| `FOUNDRY_WORKBENCH_TAILSCALE_AUTO_LOGIN` | No | `true` | Automatically establishes a session when a verified Tailnet identity is detected (suppressed after explicit Logout until the user clicks reconnect). |
| `FOUNDRY_WORKBENCH_TOKEN_FALLBACK` | No | `true` | Set to `false` to disable `POST /workbench/auth/token` manual token login in production once identity login is verified. |
| `FOUNDRY_WORKBENCH_SESSION_IDLE_TTL_SECONDS` | No | `28800` (8h) | Sliding inactivity timeout (`300`–`604800`). |
| `FOUNDRY_WORKBENCH_SESSION_MAX_TTL_SECONDS` | No | `604800` (7d) | Absolute session lifetime cap (`600`–`2592000`). |

---

## 3. GCP Control Plane (`monday-control-plane-gcp`) Tailscale HTTPS Rollout

### Target Topology

```text
Browser (Tailnet)
  │ HTTPS :443 (valid Let's Encrypt cert via Tailscale Serve)
  ▼
tailscale serve (terminates TLS, strips client Tailscale-User-*, injects verified Tailscale-User-Login)
  │ HTTP 127.0.0.1:4781 (loopback-only trusted listener)
  ▼
nginx (127.0.0.1:4781 -> passes Tailscale-User-* headers to gateway)
  │
  ├── 127.0.0.1:3000  Foundry Gateway (verifies socket peer is 127.0.0.1 -> issues __Host-foundry_wb)
  │
nginx (<tailscale-ip>:4780 & 127.0.0.1:4780 -> STRIPS Tailscale-User-* headers; Bearer JWT CLI/cron only)
```

> **Security Invariant:** The non-Tailscale-Serve listener (`:4780`) **MUST strip** `Tailscale-User-Login`, `Tailscale-User-Name`, and `Tailscale-User-Profile-Pic` before proxying to Foundry Gateway, and the trusted Tailscale Serve listener (`127.0.0.1:4781`) **MUST bind strictly to `127.0.0.1`**. This prevents any Tailnet host from forging identity headers directly against `:4780`.

### Step 1: Create the Explicit Identity Allowlist File

Find your exact Tailscale login (`tailscale status --json | jq -r '.Self.UserID as $u | .User[$u].LoginName'`), then create `/etc/monday-foundry/tailscale-identities.json` owned by the Foundry runtime user (`chmod 600`):

```json
{
  "your-login@example.com": {
    "subject": "operator",
    "tenant": "monday-local",
    "displayName": "Monday Operator",
    "scopes": ["ontology:read", "ontology:write", "tasks:read", "tasks:write"]
  }
}
```

### Step 2: Apply Schema Upgrade & Runtime Role Grant

Upgrading Foundry (`manage-installation upgrade`) creates `<schema>.workbench_sessions` automatically. If upgrading an existing database in place without re-running `bootstrap.mjs`, ensure the least-privilege runtime role (`monday_runtime`) has DML access on the new table (replace `eigos_monday` with your `EIGOS_PG_SCHEMA` if different):

```sql
CREATE TABLE IF NOT EXISTS eigos_monday.workbench_sessions (
  session_id uuid PRIMARY KEY,
  token_hash text NOT NULL UNIQUE,
  owner text NOT NULL,
  subject text,
  display_name text,
  email text,
  auth_method text NOT NULL,
  provider_id text NOT NULL,
  client_id text,
  scopes jsonb NOT NULL DEFAULT '[]'::jsonb,
  created_at timestamptz NOT NULL DEFAULT now(),
  last_seen_at timestamptz NOT NULL DEFAULT now(),
  idle_expires_at timestamptz NOT NULL,
  absolute_expires_at timestamptz NOT NULL,
  revoked_at timestamptz,
  revoke_reason text,
  user_agent text,
  ip_address text
);
CREATE INDEX IF NOT EXISTS workbench_sessions_owner_active
  ON eigos_monday.workbench_sessions(owner, last_seen_at DESC)
  WHERE revoked_at IS NULL;
CREATE INDEX IF NOT EXISTS workbench_sessions_expiry
  ON eigos_monday.workbench_sessions(absolute_expires_at);

GRANT SELECT, INSERT, UPDATE, DELETE ON eigos_monday.workbench_sessions TO monday_runtime;
```

### Step 3: Split nginx Listeners (Trusted Tailscale Serve vs. Machine Bearer)

```nginx
# 1. Loopback-only listener exclusively for `tailscale serve --https=443 http://127.0.0.1:4781`
server {
  listen 127.0.0.1:4781;
  client_max_body_size 20m;

  location = /.well-known/jwks.json {
    default_type application/json;
    alias /etc/monday-foundry/jwks.json;
  }

  location / {
    proxy_pass http://127.0.0.1:3000;
    proxy_set_header Host monday-control-plane-gcp.tail6046a5.ts.net;
    proxy_set_header X-Forwarded-Proto https;
    # Forward Tailscale Serve verified identity headers (cannot be reached outside loopback)
    proxy_set_header Tailscale-User-Login $http_tailscale_user_login;
    proxy_set_header Tailscale-User-Name $http_tailscale_user_name;
    proxy_connect_timeout 5s;
    proxy_read_timeout 60s;
  }
}

# 2. Existing :4780 listener for local cron jobs, health checks, and Bearer JWT CLI/Agents.
#    Explicitly strips Tailscale-User-* headers so direct :4780 callers can NEVER forge identity.
server {
  listen 127.0.0.1:4780;
  listen <tailscale-ip>:4780;
  client_max_body_size 20m;

  location = /.well-known/jwks.json {
    default_type application/json;
    alias /etc/monday-foundry/jwks.json;
  }

  location / {
    proxy_pass http://127.0.0.1:3000;
    proxy_set_header Host monday-control-plane-gcp.tail6046a5.ts.net;
    proxy_set_header Tailscale-User-Login "";
    proxy_set_header Tailscale-User-Name "";
    proxy_set_header Tailscale-User-Profile-Pic "";
    proxy_connect_timeout 5s;
    proxy_read_timeout 60s;
  }
}
```

Reload nginx (`sudo nginx -t && sudo systemctl reload nginx`).

### Step 4: Configure Foundry Gateway Environment & Restart

Add the following to the Foundry gateway systemd environment file:

```ini
PUBLIC_URL=https://monday-control-plane-gcp.tail6046a5.ts.net
FOUNDRY_WORKBENCH_TAILSCALE_AUTH=headers
FOUNDRY_WORKBENCH_TAILSCALE_TENANT=monday-local
FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE=/etc/monday-foundry/tailscale-identities.json
FOUNDRY_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS=127.0.0.1,::1
FOUNDRY_WORKBENCH_TAILSCALE_AUTO_LOGIN=true
FOUNDRY_WORKBENCH_SESSION_IDLE_TTL_SECONDS=28800
FOUNDRY_WORKBENCH_SESSION_MAX_TTL_SECONDS=604800
# After verifying Tailscale login works end-to-end, uncomment to ban manual token paste:
# FOUNDRY_WORKBENCH_TOKEN_FALLBACK=false
```

Restart the gateway service (`sudo systemctl restart monday-foundry-gateway`).

### Step 5: Enable Tailscale Serve HTTPS

1. Confirm **HTTPS Certificates** is enabled in Tailscale Admin Console (`DNS -> HTTPS Certificates`).
2. Bind Tailscale Serve to the loopback-only nginx listener:
   ```bash
   sudo tailscale serve --bg --https=443 http://127.0.0.1:4781
   tailscale serve status
   ```
3. Open `https://monday-control-plane-gcp.tail6046a5.ts.net/workbench` in your browser:
   - Valid HTTPS certificate (no browser "不安全" warning)
   - Automatic zero-click authentication mapped to `operator` (`__Host-foundry_wb` `HttpOnly; Secure; SameSite=Strict` cookie)
   - Active session visibility and revocation under **我的身份**

### Step 6: Verification & Negative Security Checks

```bash
# 1. Verify HTTPS Workbench config advertises tailscale auto-login
curl -sS https://monday-control-plane-gcp.tail6046a5.ts.net/workbench/config | jq '{sessionsEnabled, autoLoginProvider, reservedProviders}'

# 2. Negative check: forging Tailscale-User-Login directly on :4780 MUST return 403
curl -i -X POST http://monday-control-plane-gcp.tail6046a5.ts.net:4780/workbench/auth/tailscale/login \
  -H 'Tailscale-User-Login: your-login@example.com' \
  -H 'Content-Type: application/json' -d '{}'

# 3. Verify local healthcheck and existing Bearer JWT CLI scripts still succeed on 127.0.0.1:4780
curl -sS http://127.0.0.1:4780/health | jq '{status, ontologyRelease}'
```

### Rollback

```bash
sudo tailscale serve --https=443 off
# Restore previous PUBLIC_URL / remove FOUNDRY_WORKBENCH_TAILSCALE_AUTH from gateway env
sudo systemctl restart monday-foundry-gateway
```
