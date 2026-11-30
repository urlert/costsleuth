"""Static checks for the Snowflake query files (no Snowflake account needed).

For every labeled part: fill placeholders with sample values, then check that
  * each statement parses with sqlglot's Snowflake dialect (flow-operator chains are skipped),
  * every column read from a SNOWFLAKE view is in the docs-verified column list below,
  * every statement reading a history view is time-bounded (DATEADD) unless it's a LIMIT 0 probe.

Run:  pip install -r requirements-dev.txt && python3 tests/snowflake/lint_queries.py
When you use a new column, verify it in the Snowflake docs and add it to VIEW_COLUMNS.
"""
import importlib.util
import pathlib
import re
import sys

try:
    import sqlglot
    from sqlglot import exp
    from sqlglot.optimizer.scope import traverse_scope
except ImportError:
    sys.exit("lint_queries.py needs sqlglot: pip install -r requirements-dev.txt")

ROOT = pathlib.Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("sfrun", ROOT / "skills/costsleuth/platforms/snowflake/scripts/sfrun.py")
sfrun = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sfrun)

SAMPLES = [
    "LOOKBACK_DAYS=30", "QH_DAYS=7", "WAREHOUSE_NAME=BI_WH", "CURRENT_AUTO_SUSPEND_S=600",
    "ROLE_NAME=COSTSLEUTH_RO", "MODEL_IDENTIFIER=model.proj.fct_orders",
    "TABLE_NAMES='DB.SCH.T1', 'DB.SCH.T2'", "QUERY_IDS='01b2-0001', '01b2-0002'",
    "MIN_START=2026-11-28 00:00:00", "MAX_START=2026-11-29 23:59:59",
    "EXCLUDE_USERS='OPTIMIZER_SVC'", "QH_FILTER=warehouse_name IN ('BI_WH')",
    "ADAPTIVE_WAREHOUSES='ADAPT_WH'", "TAG_KEY=accountId",
]

# Column lists verified against docs.snowflake.com (2026-11-30). Keep in sync when adding columns.
VIEW_COLUMNS = {k: set(v.split()) for k, v in {
    "WAREHOUSE_METERING_HISTORY": "start_time end_time warehouse_id warehouse_name credits_used credits_used_compute credits_used_cloud_services credits_attributed_compute_queries",
    "WAREHOUSE_LOAD_HISTORY": "start_time end_time warehouse_id warehouse_name avg_running avg_queued_load avg_queued_provisioning avg_blocked",
    "WAREHOUSE_EVENTS_HISTORY": "timestamp warehouse_id warehouse_name cluster_number event_name event_reason event_state user_name role_name query_id size cluster_count warehouse_type resource_constraint",
    "METERING_HISTORY": "service_type start_time end_time entity_id entity_type name database_id database_name schema_id schema_name credits_used_compute credits_used_cloud_services credits_used bytes rows files",
    "METERING_DAILY_HISTORY": "service_type usage_date credits_used_compute credits_used_cloud_services credits_used credits_adjustment_cloud_services credits_billed",
    "QUERY_HISTORY": "query_id query_text query_type session_id user_name role_name warehouse_id warehouse_name warehouse_size warehouse_type cluster_number query_tag execution_status error_code error_message start_time end_time total_elapsed_time execution_time compilation_time queued_overload_time queued_provisioning_time bytes_scanned percentage_scanned_from_cache bytes_written rows_produced rows_inserted rows_updated rows_deleted partitions_scanned partitions_total bytes_spilled_to_local_storage bytes_spilled_to_remote_storage credits_used_cloud_services query_hash query_parameterized_hash database_name schema_name query_acceleration_bytes_scanned query_acceleration_partitions_scanned query_acceleration_upper_limit_scale_factor",
    "QUERY_ATTRIBUTION_HISTORY": "query_id parent_query_id root_query_id warehouse_id warehouse_name query_hash query_parameterized_hash query_tag user_name start_time end_time credits_attributed_compute credits_used_query_acceleration",
    "QUERY_METERING_HISTORY": "query_id warehouse_id warehouse_name query_metering_hour query_start_time query_end_time parent_query_id root_query_id user_id user_name role_name query_hash query_parameterized_hash query_tag credits_used_compute credits_used_cloud_services credits_used",
    "SESSIONS": "session_id created_on user_name authentication_method login_event_id client_application_version client_application_id client_environment client_build_id client_version",
    "ACCESS_HISTORY": "query_id query_start_time user_name direct_objects_accessed base_objects_accessed objects_modified object_modified_by_ddl policies_referenced parent_query_id root_query_id",
    "TABLE_STORAGE_METRICS": "id table_name table_schema_id table_schema table_catalog_id table_catalog clone_group_id is_transient active_bytes time_travel_bytes failsafe_bytes retained_for_clone_bytes deleted table_created table_dropped table_entered_failsafe schema_created schema_dropped catalog_created catalog_dropped comment instance_id",
    "TABLES": "table_id table_name table_schema_id table_schema table_catalog_id table_catalog table_owner table_type is_transient clustering_key row_count bytes retention_time created last_altered last_ddl last_ddl_by deleted auto_clustering_on comment",
    "STORAGE_USAGE": "usage_date storage_bytes stage_bytes failsafe_bytes hybrid_table_storage_bytes",
    "DATABASE_STORAGE_USAGE_HISTORY": "usage_date database_id database_name deleted average_database_bytes average_failsafe_bytes average_hybrid_table_storage_bytes",
    "AUTOMATIC_CLUSTERING_HISTORY": "start_time end_time credits_used num_bytes_reclustered num_rows_reclustered table_id table_name schema_id schema_name database_id database_name instance_id",
    "SEARCH_OPTIMIZATION_HISTORY": "start_time end_time credits_used index_id index_name index_type base_table_id base_table_name schema_id schema_name database_id database_name",
    "MATERIALIZED_VIEW_REFRESH_HISTORY": "start_time end_time credits_used table_id table_name schema_id schema_name database_id database_name",
    "DYNAMIC_TABLE_REFRESH_HISTORY": "name schema_name database_name id schema_id database_id state state_code state_message query_id data_timestamp refresh_start_time refresh_end_time completion_target qualified_name last_completed_dependency statistics refresh_action reinit_reason refresh_trigger target_lag_sec graph_history_valid_from",
    "QUERY_ACCELERATION_HISTORY": "start_time end_time credits_used warehouse_id warehouse_name",
    "SERVERLESS_TASK_HISTORY": "start_time end_time credits_used task_id task_name schema_id schema_name database_id database_name instance_id",
    "PIPE_USAGE_HISTORY": "pipe_id pipe_name start_time end_time credits_used bytes_inserted files_inserted bytes_billed",
    "DATA_TRANSFER_HISTORY": "start_time end_time source_cloud source_region target_cloud target_region bytes_transferred transfer_type",
    "USAGE_IN_CURRENCY_DAILY": "organization_name contract_number account_name account_locator region service_level usage_date usage_type usage currency usage_in_currency balance_source billing_type rating_type service_type is_adjustment",
}.items()}
SNAPSHOT_VIEWS = {"TABLE_STORAGE_METRICS", "TABLES"}  # current state, no time column


def main() -> int:
    values = sfrun.resolve_values(SAMPLES)
    problems, parsed, skipped = [], 0, 0
    for pid, part in sfrun.load_parts().items():
        for stmt in sfrun.split_statements(sfrun.fill(part["sql"], values)):
            code = sfrun.code_only(stmt).upper()
            views = {v for v in VIEW_COLUMNS if re.search(rf"\bACCOUNT_USAGE\.{v}\b|\bORGANIZATION_USAGE\.{v}\b", code)}
            if views - SNAPSHOT_VIEWS and "DATEADD(" not in code and "LIMIT 0" not in code:
                problems.append(f"{pid}: reads {sorted(views)} without a DATEADD time bound")
            if "->>" in stmt:
                skipped += 1
                continue
            try:
                trees = [t for t in sqlglot.parse(stmt, read="snowflake") if t is not None]
            except sqlglot.errors.ParseError as e:
                problems.append(f"{pid}: parse error: {str(e).splitlines()[0][:200]}")
                continue
            parsed += 1
            for tree in trees:
                if not isinstance(tree, exp.Query):
                    continue
                for scope in traverse_scope(tree):
                    srcs = {name: s.name.upper() for name, s in scope.sources.items()
                            if isinstance(s, exp.Table) and s.name.upper() in VIEW_COLUMNS}
                    aliases = {a.alias.lower() for a in scope.expression.find_all(exp.Alias)}
                    for col in scope.columns:
                        name = col.name.lower()
                        view = srcs.get(col.table) if col.table else (
                            next(iter(srcs.values())) if len(scope.sources) == 1 and srcs else None)
                        if view and name not in VIEW_COLUMNS[view] and name not in aliases:
                            problems.append(f"{pid}: column {name!r} is not a verified {view} column")
    print(f"parsed {parsed} statements, skipped {skipped} flow-operator chains")
    for p in sorted(set(problems)):
        print("PROBLEM", p)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
