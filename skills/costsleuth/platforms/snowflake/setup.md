# Snowflake setup: read-only access for costsleuth

One-time setup, about 10 minutes, run by someone with `ACCOUNTADMIN`. It creates:

| Object | Purpose |
|---|---|
| Role `COSTSLEUTH_RO` | Read-only access to the `SNOWFLAKE` usage views. It can't read business data or change anything. |
| Warehouse `COSTSLEUTH_WH` | X-Small, 60 s auto-suspend, 10-minute statement timeout, capped by a resource monitor |
| User `COSTSLEUTH_SVC` | A dedicated service user with key-pair auth, which holds **only** the role above |

> **Why a dedicated user?** Since 2025, new Snowflake users default to `DEFAULT_SECONDARY_ROLES = ('ALL')`, and secondary roles authorize every SQL action except `CREATE`. If you grant `COSTSLEUTH_RO` to your own (admin) user, your other roles stay active in the session, and the session is **not** read-only. The preflight check stops if it detects this.

## 1. Role, warehouse and guardrails

```sql
USE ROLE ACCOUNTADMIN;

CREATE ROLE IF NOT EXISTS COSTSLEUTH_RO
  COMMENT = 'costsleuth: read-only cost investigation';

-- Read-only usage views in the SNOWFLAKE database
GRANT DATABASE ROLE SNOWFLAKE.USAGE_VIEWER      TO ROLE COSTSLEUTH_RO;  -- metering, storage, serverless, warehouse history
GRANT DATABASE ROLE SNOWFLAKE.GOVERNANCE_VIEWER TO ROLE COSTSLEUTH_RO;  -- QUERY_HISTORY, ACCESS_HISTORY
GRANT DATABASE ROLE SNOWFLAKE.OBJECT_VIEWER     TO ROLE COSTSLEUTH_RO;  -- TABLES

-- Optional: attribute queries to client tools (SESSIONS view). SECURITY_VIEWER also exposes
-- login and user metadata, so grant it only if you want that attribution.
-- GRANT DATABASE ROLE SNOWFLAKE.SECURITY_VIEWER TO ROLE COSTSLEUTH_RO;

-- Let SHOW WAREHOUSES list every warehouse (otherwise it shows only warehouses this role has a grant on)
GRANT MONITOR USAGE ON ACCOUNT TO ROLE COSTSLEUTH_RO;

-- Small, self-suspending compute for the investigation itself
CREATE WAREHOUSE IF NOT EXISTS COSTSLEUTH_WH
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  STATEMENT_TIMEOUT_IN_SECONDS = 600
  COMMENT = 'costsleuth: read-only cost investigation';
GRANT USAGE ON WAREHOUSE COSTSLEUTH_WH TO ROLE COSTSLEUTH_RO;

-- Hard cap on what investigations can spend (a full investigation typically uses well under 1 credit)
CREATE RESOURCE MONITOR IF NOT EXISTS COSTSLEUTH_RM WITH
  CREDIT_QUOTA = 5
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 100 PERCENT DO SUSPEND_IMMEDIATE;
ALTER WAREHOUSE COSTSLEUTH_WH SET RESOURCE_MONITOR = COSTSLEUTH_RM;
```

*Simpler but broader alternative:* `GRANT IMPORTED PRIVILEGES ON DATABASE SNOWFLAKE TO ROLE COSTSLEUTH_RO;` replaces the three database-role grants. It grants **every** `SNOWFLAKE` database role, security metadata included.

## 2. Dedicated service user (key-pair auth)

Generate a key pair on the machine where your agent runs:

```bash
mkdir -p ~/.snowflake
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out ~/.snowflake/costsleuth_key.p8 -nocrypt
openssl rsa -in ~/.snowflake/costsleuth_key.p8 -pubout -out ~/.snowflake/costsleuth_key.pub
chmod 600 ~/.snowflake/costsleuth_key.p8
# The public key as one line, without the BEGIN/END lines:
grep -v -- '-----' ~/.snowflake/costsleuth_key.pub | tr -d '\n'; echo
```

(To protect the private key with a passphrase, drop `-nocrypt`. Your client then needs the passphrase.)

```sql
USE ROLE ACCOUNTADMIN;  -- or USERADMIN

CREATE USER IF NOT EXISTS COSTSLEUTH_SVC
  TYPE = SERVICE
  RSA_PUBLIC_KEY = '<the one-line public key from above>'
  DEFAULT_ROLE = COSTSLEUTH_RO
  DEFAULT_WAREHOUSE = COSTSLEUTH_WH
  DEFAULT_SECONDARY_ROLES = ()
  COMMENT = 'costsleuth: read-only cost investigation';

GRANT ROLE COSTSLEUTH_RO TO USER COSTSLEUTH_SVC;  -- a default role is not granted automatically
```

`TYPE = SERVICE` users can't log in with a password or MFA, which suits a key-based tool. Grant this user **no other roles**.

### Alternative: your own user (when you can't create a service user)

For a trial on an account where you can't create users, grant the role to yourself:

```sql
GRANT ROLE COSTSLEUTH_RO TO USER <your_user>;
```

Set `role = "COSTSLEUTH_RO"` in the connection below, and use the authenticator your organization requires (e.g. `authenticator = "externalbrowser"` for SSO, which may open a browser). **Tell the agent the connection uses your own user.** It then starts every call with `USE SECONDARY ROLES NONE;`, so only `COSTSLEUTH_RO` is active, and preflight checks that it worked.

This is weaker than a dedicated user, because read-only depends on that prefix rather than on the user itself. Use it for trials, and switch to the service user for regular use.

## 3. Connect your agent

### Option A: Snowflake CLI (recommended; works in any agent with a shell)

Install the CLI (Python 3.11+ for the pip routes):

```bash
brew install snowflake-cli        # or: pipx install snowflake-cli  /  uv tool install snowflake-cli
```

Add a connection named `costsleuth`. Snowflake CLI reads connections from `~/.snowflake/connections.toml`, or from `[connections.<name>]` sections in `~/.snowflake/config.toml`. **If `connections.toml` exists, connections in `config.toml` are ignored**, so add it to whichever file you already use. In `connections.toml`:

```toml
[costsleuth]
account = "<orgname>-<accountname>"
user = "COSTSLEUTH_SVC"
authenticator = "SNOWFLAKE_JWT"
private_key_file = "~/.snowflake/costsleuth_key.p8"
role = "COSTSLEUTH_RO"
warehouse = "COSTSLEUTH_WH"
```

(In `config.toml`, use the section header `[connections.costsleuth]` instead.) Then:

```bash
chmod 600 ~/.snowflake/connections.toml
snow connection test -c costsleuth
```

Tell the agent to use the `costsleuth` connection. The playbook explains how it runs queries.

#### The costsleuth runner (recommended)

The skill ships a small query runner, `scripts/sfrun.py`, that uses the **same `costsleuth` connection** (it reads `connections.toml`). It runs a batch of queries in one session, enforces the read-only allowlist in code, and returns compact results. It needs the Snowflake Python connector:

```bash
pip install snowflake-connector-python      # or let the agent run it via: uv run --with snowflake-connector-python ...
python3 <skill folder>/platforms/snowflake/scripts/sfrun.py -c costsleuth 00A   # quick test
```

**Already have the Snowflake CLI?** Its bundled Python includes the connector, so nothing needs installing. Find it and run the runner with it:

```bash
SNOW_PY="$(dirname "$(python3 -c 'import os,shutil; print(os.path.realpath(shutil.which("snow")))')")/python"
"$SNOW_PY" <skill folder>/platforms/snowflake/scripts/sfrun.py -c costsleuth 00A
# Homebrew example: /opt/homebrew/Cellar/snowflake-cli/<version>/libexec/bin/python
```

That works for Homebrew and pipx installs. The standalone installer ships a binary without a reusable Python. If the connector is missing, the runner's error message suggests this path automatically.

Keep the connection in `connections.toml`. The Python connector's support for `[connections.<name>]` sections in `config.toml` isn't documented.

#### SSO (browser login)

If your organization requires SSO, set `authenticator = "externalbrowser"` in the connection. The runner logs in once per call, which is one call per phase, not per query. To avoid a browser prompt on every call, an account admin can allow the login token to be cached:

```sql
ALTER ACCOUNT SET ALLOW_ID_TOKEN = TRUE;   -- default FALSE; ACCOUNTADMIN
```

With that set, the Python connector (5.0+) caches the token by default (`client_store_temporary_credential`): in the OS keychain on macOS and Windows, and in a `0600` file under `~/.cache/snowflake/` on Linux. That is a credential stored on your machine, so whether to enable it is your security team's call. The key-pair service user above avoids the question entirely.

### Option B: Snowflake-managed MCP server (Claude Desktop / claude.ai, or any MCP client)

Snowflake hosts an MCP server object in your account. Its `SYSTEM_EXECUTE_SQL` tool runs SQL with `read_only: true`, which allows only read operations. Snowflake documents this setup in [Snowflake-managed MCP server](https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-agents-mcp).

```sql
USE ROLE ACCOUNTADMIN;
CREATE DATABASE IF NOT EXISTS COSTSLEUTH;
CREATE SCHEMA IF NOT EXISTS COSTSLEUTH.MCP;

CREATE MCP SERVER COSTSLEUTH.MCP.COSTSLEUTH_SQL
  FROM SPECIFICATION $$
    tools:
      - title: "Read-only SQL"
        name: "run_sql"
        type: "SYSTEM_EXECUTE_SQL"
        description: "Run read-only SQL against Snowflake usage views for cost investigation."
        config:
          read_only: true
          query_timeout: 600
          warehouse: "COSTSLEUTH_WH"
  $$;

GRANT USAGE ON DATABASE COSTSLEUTH TO ROLE COSTSLEUTH_RO;
GRANT USAGE ON SCHEMA COSTSLEUTH.MCP TO ROLE COSTSLEUTH_RO;
GRANT USAGE ON MCP SERVER COSTSLEUTH.MCP.COSTSLEUTH_SQL TO ROLE COSTSLEUTH_RO;
-- SYSTEM_EXECUTE_SQL runs through the Cortex Agents API and needs this database role:
GRANT DATABASE ROLE SNOWFLAKE.CORTEX_USER TO ROLE COSTSLEUTH_RO;
```

- **Endpoint:** `https://<account_url>/api/v2/databases/COSTSLEUTH/schemas/MCP/mcp-servers/COSTSLEUTH_SQL` (use hyphens, not underscores, in the account hostname).
- **Claude Desktop / claude.ai:** Settings → Connectors → Add custom connector, using an OAuth security integration as described in Snowflake's guide. OAuth sessions use the connecting user's `DEFAULT_ROLE`, so connect as a user whose default role is `COSTSLEUTH_RO`, and that has no other write-capable roles.
- **Header-based clients:** Snowflake also accepts a programmatic access token (`Authorization: Bearer <PAT>`) restricted to `COSTSLEUTH_RO`. For service users, PATs require a network policy. In Claude Code this should work with `claude mcp add --transport http snowflake <endpoint> --header "Authorization: Bearer <PAT>"`, but we haven't tested it yet. Keep the token out of committed config files.
- **Known limits:** Snowflake documents `read_only` as allowing "SELECT queries". If `SHOW WAREHOUSES` is refused, the playbook asks you to paste its output from Snowsight. Responses are truncated at 250 KB.
- **Extra guard (optional):** `ALTER ACCOUNT SET CORTEX_MCP_SERVER_FORCE_SQL_EXEC_READ_ONLY = TRUE;` forces read-only SQL for every MCP server in the account.

### Other MCP servers

Any MCP server that runs SQL works if it connects as `COSTSLEUTH_SVC`. The role keeps it read-only even if the server allows every statement type. (The open-source Snowflake Labs MCP server was deprecated in May 2026 in favor of Option B.)

## 4. Verify

```bash
snow sql -c costsleuth -q "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_SECONDARY_ROLES()"
```

You should see `COSTSLEUTH_SVC`, `COSTSLEUTH_RO`, and no secondary roles. The agent runs the full preflight (`queries/00_preflight.sql`) at the start of every investigation.

## Edition and data availability

| Data | Requirement | If missing |
|---|---|---|
| Most `ACCOUNT_USAGE` views | Any edition; up to 365 days of history | — |
| `QUERY_ATTRIBUTION_HISTORY` (per-query credits) | Data from mid-August 2024; up to 8 h latency | Estimates from execution time × warehouse size |
| `ACCESS_HISTORY` (who reads which tables) | Enterprise Edition or higher | Unused-table checks drop to low confidence |
| Search optimization, materialized views | Enterprise Edition or higher | Not applicable |
| `SESSIONS` (client tools) | `SECURITY_VIEWER` (optional) | Attribution by user, role and query tag only |
| `ORGANIZATION_USAGE` (your actual $ rate) | Organization billing access (rare) | The agent asks you for your rate |

## What leaves Snowflake

Through your agent, the AI model sees aggregated usage numbers; warehouse, database, table, role and user names; dbt model names; and query text **samples with string literals replaced by `?` and truncated to 300 characters**. It never reads rows from your business tables.

## Remove everything

```sql
USE ROLE ACCOUNTADMIN;
DROP USER IF EXISTS COSTSLEUTH_SVC;
DROP WAREHOUSE IF EXISTS COSTSLEUTH_WH;
DROP RESOURCE MONITOR IF EXISTS COSTSLEUTH_RM;
DROP DATABASE IF EXISTS COSTSLEUTH;   -- only if you created the MCP server (Option B)
DROP ROLE IF EXISTS COSTSLEUTH_RO;
```
