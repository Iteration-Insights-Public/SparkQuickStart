"""Every load-context section's parsed values, as they were before F256 froze the sections.

Captured from `main` at 9aeb508, before any section was frozen; never regenerate it from the
code it pins. `CASES` maps a case to (section class name, raw section); `SNAPSHOT` holds each
built section's public attributes (`to_dict()` for the mapping sections) as sorted JSON.
"""
from __future__ import annotations

_FULL_SCD = {
    "business_key_column": "Id", "row_key_column": "rk", "hash_column": "h", "version_column": "v",
    "effective_from_column": "ef", "effective_to_column": "et", "current_flag_column": "cf",
    "deleted_flag_column": "df", "source_system_column": "ss", "correlation_id_column": "ci",
    "default_max_timestamp": "9999-12-31T00:00:00Z", "current_flag_value": "1", "inactive_flag_value": "0",
    "deleted_flag_value": "D", "not_deleted_flag_value": "K", "source_deleted_flag_value": "X",
    "hash_separator": "|", "load_type": "Full", "source_system_from_source": True,
    "source_deleted_flag_column": "sdf", "exclude_from_hash": ["a", "b"], "scd_row_hashing": True,
}
_FULL_DV = {"business_key_column": "Id", "hash_algorithm": "md5", "load_ts_column": "lt",
            "load_end_ts_column": "let", "pipeline_run_id_column": "pr", "hash_separator": "||",
            "exclude_from_hash": ["c"], "deleted_flag_column": "del"}

CASES = {
    "global_full": ("GlobalContext", {"id": "e", "entity_name": "E", "source_system": "S",
                    "target_table_path": "/t", "staging_table_path": "/s",
                    "staging_table_schema": {"type": "struct", "fields": [{"name": "a", "type": "string",
                                             "nullable": True, "metadata": {}}]},
                    "load_timestamp": "2026-11-13T10:00:00Z", "notebook_timeout_seconds": "120"}),
    "global_min": ("GlobalContext", {"load_timestamp": "2026-11-13T10:00:00Z"}),
    "staging_stages": ("StagingContext", {"stages": [{"nb_name": "A", "path": "/p",
                       "staging_context": {"region": "EU", "list": [1, {"x": 2}]}}, {"nb_name": "B"}]}),
    "staging_empty": ("StagingContext", {}),
    **{f"scd_{t}_min": ("TargetContext", {"scd_type": t, "business_key_column": "Id",
                        **({"link_hub_key_columns": ["HA", "HB"]} if t == "dv_link" else {})})
       for t in ("scd1", "scd2", "dv_hub", "dv_satellite", "dv_link", "landing")},
    "scd_scd2_full": ("TargetContext", {"scd_type": "scd2", **_FULL_SCD}),
    "scd_dv_satellite_full": ("TargetContext", {"scd_type": "dv_satellite", **_FULL_DV}),
    "runtime_min": ("RuntimeContext", {}),
    "runtime_full": ("RuntimeContext", {"correlation_id": "c", "pipeline_run_id": "r", "pipeline_name": "p",
                     "application_name": "a", "max_parallel_staging": 3, "serverless": True,
                     "capture_partitions": False, "capture_row_counts": True, "capture_plans": True,
                     "materialize_strategy": "cache", "parallel_execution_enabled": True}),
    "logging_full": ("LoggingContext", {"logging_level": "DEBUG", "log_file_name": "f", "log_file_dir": "/l",
                     "verbose": True, "suppress_stdout_tail": True}),
    "hwm_full": ("HWMContext", {"hwm_column_name": "ts", "hwm_value": "2026-01-01", "target_hwm_column": None}),
    "dqd_full": ("DQDContext", {"source_kind": "table", "source_identifier": "t",
                 "source_columns": [{"name": "a"}], "filters": ["a > 1"], "transformations": [{"x": "y"}],
                 "selection": ["a"], "workspace_id": "w", "lakehouse_id": "l", "eager_materialize_source": True}),
    "extensions": ("ExtensionsContext", {"acme": {"rules": [1, 2], "on": True}}),
    "source": ("SourceContext", {"kind": "bc", "company": {"name": "Contoso"}}),
}

# Defaults and `null`-as-not-given, added after F256's review; captured from 9aeb508 too.
CASES.update({
    "logging_min": ("LoggingContext", {}),
    "hwm_min": ("HWMContext", {"hwm_column_name": "ts"}),
    "dqd_min": ("DQDContext", {"source_kind": "delta", "source_identifier": "t"}),
    "scd_scd2_nulls": ("TargetContext", {"scd_type": "scd2", "business_key_column": "Id", "hash_separator": None,
                       "current_flag_value": None, "default_max_timestamp": None, "version_column": None,
                       "exclude_from_hash": None, "source_deleted_flag_column": None}),
    "scd_dv_hub_nulls": ("TargetContext", {"scd_type": "dv_hub", "business_key_column": "Id", "hash_separator": None,
                         "hash_algorithm": None, "load_ts_column": None, "pipeline_run_id_column": None}),
})

SNAPSHOT: dict[str, str] = {
    'global_full': '{"entity_name": "E", "id": "e", "load_timestamp": "2026-11-13T10:00:00Z", "notebook_timeout_seconds": 120, "source_system": "S", "staging_table_path": "/s", "staging_table_schema": {"fields": [{"metadata": {}, "name": "a", "nullable": true, "type": "string"}], "type": "struct"}, "target_table_path": "/t"}',
    'global_min': '{"entity_name": "", "id": "", "load_timestamp": "2026-11-13T10:00:00Z", "notebook_timeout_seconds": 90, "source_system": null, "staging_table_path": null, "staging_table_schema": {}, "target_table_path": null}',
    'staging_stages': '{"stages": [{"nb_name": "A", "path": "/p", "staging_context": {"list": [1, {"x": 2}], "region": "EU"}}, {"nb_name": "B"}]}',
    'staging_empty': '{"stages": []}',
    'scd_scd1_min': '{"business_key_column": "Id", "correlation_id_column": "scdCorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "scdDeletedFlag", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "scdHash", "hash_separator": "~", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "scdRowKey", "scd_row_hashing": false, "scd_type": "scd1", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "scdSourceSystem", "source_system_from_source": false, "version_column": "scdVersion"}',
    'scd_scd2_min': '{"business_key_column": "Id", "correlation_id_column": "scdCorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "scdDeletedFlag", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "scdHash", "hash_separator": "~", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "scdRowKey", "scd_row_hashing": false, "scd_type": "scd2", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "scdSourceSystem", "source_system_from_source": false, "version_column": "scdVersion"}',
    'scd_dv_hub_min': '{"business_key_column": "Id", "correlation_id_column": "CorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "IsDeleted", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "HashDiff", "hash_separator": "||", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "HashKey", "scd_row_hashing": false, "scd_type": "dv_hub", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "RecordSource", "source_system_from_source": false, "version_column": "scdVersion"}',
    'scd_dv_satellite_min': '{"business_key_column": "Id", "correlation_id_column": "CorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "IsDeleted", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "HashDiff", "hash_separator": "||", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "HashKey", "scd_row_hashing": false, "scd_type": "dv_satellite", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "RecordSource", "source_system_from_source": false, "version_column": "scdVersion"}',
    'scd_dv_link_min': '{"business_key_column": "Id", "correlation_id_column": "CorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "IsDeleted", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "HashDiff", "hash_separator": "||", "inactive_flag_value": "N", "link_hub_key_columns": ["HA", "HB"], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "HashKey", "scd_row_hashing": false, "scd_type": "dv_link", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "RecordSource", "source_system_from_source": false, "version_column": "scdVersion"}',
    'scd_landing_min': '{"business_key_column": "Id", "correlation_id_column": "scdCorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "scdDeletedFlag", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "scdHash", "hash_separator": "~", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "scdRowKey", "scd_row_hashing": false, "scd_type": "landing", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "scdSourceSystem", "source_system_from_source": false, "version_column": "scdVersion"}',
    'scd_scd2_full': '{"business_key_column": "Id", "correlation_id_column": "ci", "current_flag_column": "cf", "current_flag_value": "1", "default_max_timestamp": "9999-12-31T00:00:00Z", "deleted_flag_column": "df", "deleted_flag_value": "D", "effective_from_column": "ef", "effective_to_column": "et", "exclude_from_hash": ["a", "b"], "hash_algorithm": "sha256", "hash_column": "h", "hash_separator": "|", "inactive_flag_value": "0", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Full", "not_deleted_flag_value": "K", "pipeline_run_id_column": null, "row_key_column": "rk", "scd_row_hashing": true, "scd_type": "scd2", "source_deleted_flag_column": "sdf", "source_deleted_flag_value": "X", "source_system_column": "ss", "source_system_from_source": true, "version_column": "v"}',
    'scd_dv_satellite_full': '{"business_key_column": "Id", "correlation_id_column": "CorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "del", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": ["c"], "hash_algorithm": "md5", "hash_column": "HashDiff", "hash_separator": "||", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "let", "load_ts_column": "lt", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": "pr", "row_key_column": "HashKey", "scd_row_hashing": false, "scd_type": "dv_satellite", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "RecordSource", "source_system_from_source": false, "version_column": "scdVersion"}',
    'runtime_min': '{"application_name": null, "capture_partitions": true, "capture_plans": false, "capture_row_counts": false, "correlation_id": null, "materialize_strategy": "delta", "max_parallel_staging": null, "parallel_execution_enabled": false, "pipeline_name": null, "pipeline_run_id": null, "serverless": false}',
    'runtime_full': '{"application_name": "a", "capture_partitions": false, "capture_plans": true, "capture_row_counts": true, "correlation_id": "c", "materialize_strategy": "cache", "max_parallel_staging": 3, "parallel_execution_enabled": true, "pipeline_name": "p", "pipeline_run_id": "r", "serverless": true}',
    'logging_full': '{"log_file_dir": "/l", "log_file_name": "f", "logging_level": "DEBUG", "suppress_stdout_tail": true, "verbose": true}',
    'hwm_full': '{"hwm_column_name": "ts", "hwm_value": "2026-01-01", "target_hwm_column": null}',
    'dqd_full': '{"eager_materialize_source": true, "filters": ["a > 1"], "lakehouse_id": "l", "selection": ["a"], "source_columns": [{"name": "a"}], "source_identifier": "t", "source_kind": "table", "transformations": [{"x": "y"}], "workspace_id": "w"}',
    'extensions': '{"to_dict": {"acme": {"on": true, "rules": [1, 2]}}}',
    'source': '{"to_dict": {"company": {"name": "Contoso"}, "kind": "bc"}}',
    'logging_min': '{"log_file_dir": null, "log_file_name": null, "logging_level": null, "suppress_stdout_tail": false, "verbose": false}',
    'hwm_min': '{"hwm_column_name": "ts", "hwm_value": null, "target_hwm_column": "ts"}',
    'dqd_min': '{"eager_materialize_source": false, "filters": [], "lakehouse_id": null, "selection": [], "source_columns": [], "source_identifier": "t", "source_kind": "delta", "transformations": [], "workspace_id": null}',
    'scd_scd2_nulls': '{"business_key_column": "Id", "correlation_id_column": "scdCorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "scdDeletedFlag", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "scdHash", "hash_separator": "~", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "scdRowKey", "scd_row_hashing": false, "scd_type": "scd2", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "scdSourceSystem", "source_system_from_source": false, "version_column": null}',
    'scd_dv_hub_nulls': '{"business_key_column": "Id", "correlation_id_column": "CorrelationId", "current_flag_column": "scdCurrentFlag", "current_flag_value": "Y", "default_max_timestamp": "2999-12-31 23:59:59.999999", "deleted_flag_column": "IsDeleted", "deleted_flag_value": "Y", "effective_from_column": "scdEffectiveFrom", "effective_to_column": "scdEffectiveTo", "exclude_from_hash": [], "hash_algorithm": "sha256", "hash_column": "HashDiff", "hash_separator": "||", "inactive_flag_value": "N", "link_hub_key_columns": [], "load_end_ts_column": "LoadEndTS", "load_ts_column": "LoadTS", "load_type": "Incremental", "not_deleted_flag_value": "N", "pipeline_run_id_column": null, "row_key_column": "HashKey", "scd_row_hashing": false, "scd_type": "dv_hub", "source_deleted_flag_column": null, "source_deleted_flag_value": "Y", "source_system_column": "RecordSource", "source_system_from_source": false, "version_column": "scdVersion"}',
}
