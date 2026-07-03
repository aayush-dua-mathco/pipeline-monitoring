# Pipeline Health & Execution Monitor

Rebuilt as a standalone Streamlit app (your old one ran as *Streamlit-in-Snowflake*,
which is why a Snowflake platform update broke it). This version runs anywhere —
Render, Streamlit Community Cloud, your own server — and just connects *to*
Snowflake over the network instead of living inside it.

## Data source (confirmed from your DDL)

`TASK_LOG_TABLE` is set to `IB_SILVER_DB.SCH_DIMENSIONS.PIPELINE_EXECUTION_LOG`,
which your `POPULATE_EXECUTION_LOG` procedure populates from
`INFORMATION_SCHEMA.TASK_HISTORY()` on each pipeline run.

Two column names in your screenshot don't exist verbatim in that table, so the
app maps them:
- **STAGE_NAME** (shown as "ALL STAGES COMPLETED" etc.) → `COALESCE(FAILED_STAGE, STAGE_SUMMARY, '—')`
- **GROUP_NAME** (shown as `GROUP_1`/`GROUP_2`/`GROUP_3`) → currently mapped to `PIPELINE_NAME`
  (`SILVER`/`GOLD`), because there's no column in your DDL that stores the
  dependency-tier number. If you want true `GROUP_1/2/3` values back, you'd
  need to add a `GROUP_TIER` column to `PIPELINE_EXECUTION_LOG` and populate
  it inside `POPULATE_EXECUTION_LOG()` based on each task's position in the
  DAG — happy to write that migration if you want it.

## Run Pipelines buttons

All Silver task names (`TASK_DIM_DATE`, `TASK_FACT_BILLING_ITEM`, etc.) are
taken directly from your DAG script and are correct. For Gold, your DDL only
defines 6 tasks (`TASK_AGG_DAILY_SALES`, `TASK_AGG_ORDER_METRICS`,
`TASK_AGG_MONTHLY_BILLING`, `TASK_AGG_DEALER_SALES_SHARE`,
`TASK_AGG_REGIONAL_SALES`, `TASK_AGG_HOTSHOT_EXPOSURE`) — but your screenshot
showed 12 Gold buttons under two sections with different names
(`RPT_PARTNER_PERFORMANCE`, `AGG_SAP_JERICHO_DISCREPANCY`, etc.) that aren't
in the DDL you shared. That's likely an older/production version of the Gold
DAG. **Send me that DDL and I'll add the rest of the buttons** — for now the
Gold section only shows the 6 confirmed tasks.

Note also: `TASK_GOLD_PIPELINE` is now gated by
`WHEN SYSTEM$STREAM_HAS_DATA(...)` — it only actually runs its body when
Silver just finished with zero failures. Manually clicking its button will
still call `EXECUTE TASK TASK_GOLD_PIPELINE`, which forces the run regardless
of the WHEN condition, but its body only does a git fetch + stream cleanup —
the real Gold child tasks fire on their own `AFTER` dependency once the root
completes, not from this button directly.

## Local setup

```bash
cd pipeline-dashboard
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env      # then fill in real values
```

Streamlit doesn't read `.env` natively, so for local testing either:
- `pip install python-dotenv` and add `from dotenv import load_dotenv; load_dotenv()` at the top of `app.py`, **or**
- copy `.env.example` values into `.streamlit/secrets.toml` instead (Streamlit reads that automatically):

```toml
SNOWFLAKE_ACCOUNT = "your_account_identifier"
SNOWFLAKE_USER = "your_username"
SNOWFLAKE_PASSWORD = "your_password"
SNOWFLAKE_ROLE = "your_role"
SNOWFLAKE_WAREHOUSE = "your_warehouse"
SNOWFLAKE_DATABASE = "your_database"
SNOWFLAKE_SCHEMA = "your_schema"
TASK_LOG_TABLE = "YOUR_DB.YOUR_SCHEMA.TASK_RUN_LOG"
```

Run it:
```bash
streamlit run app.py
```

## Deploying to Render (free tier)

1. Push this folder to a **GitHub repo** (private is fine — Render can access private repos once you connect your GitHub account).
2. On [render.com](https://render.com) → **New +** → **Web Service** → connect the repo.
3. Render should auto-detect `render.yaml`. If not, set manually:
   - **Environment**: Python 3
   - **Build Command**: `pip install -r requirements.txt`
   - **Start Command**: `streamlit run app.py --server.port=$PORT --server.address=0.0.0.0`
4. Under **Environment → Environment Variables**, add the values you currently
   have stored as Azure DevOps Library secrets:
   `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_ROLE`,
   `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `TASK_LOG_TABLE`.
5. Deploy. Render's free web services spin down after ~15 min of inactivity and
   take ~30–60s to wake back up on the next visit — fine for an internal
   dashboard, just a heads up.

## Files

| File | Purpose |
|---|---|
| `app.py` | The whole app — Snowflake connection, both pages |
| `requirements.txt` | Pinned dependency versions |
| `render.yaml` | Render deploy config |
| `.streamlit/config.toml` | Theme (matches the green banner from your old dashboard) |
