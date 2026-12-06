"""The staging notebooks' payload as it was before F254, byte for byte.

Captured from `LoadContextManager.build_staging_phase_context` on `main` at 447d1bf, before
the payload was built by `staging_phase`; never regenerate it from the code it pins. F259 moved its
`scd_context` subset into `target_context` (`kind`, the core columns, the flag columns under
`properties`), rewritten from the captured values, not from the new code.
"""
from __future__ import annotations

import json


def entity(scd_type="scd2", hwm=False, log_dir=True, ext=False):
    keys = {"link_hub_key_columns": ["HubA", "HubB"]} if scd_type == "dv_link" else {}
    return json.dumps({
        "global_context": {"id": "e", "entity_name": "E", "source_system": "CRM",
                           "target_table_path": "{DataStorageLakehouse}/Tables/t",
                           "staging_table_path": "{DataStorageLakehouse}/Tables/stg",
                           "staging_table_schema": {"type": "struct", "fields": []},
                           "load_timestamp": "2026-11-13T10:00:00Z"},
        "staging_context": {"stages": [
            {"nb_name": "NB_A", "staging_context": {"region": "EU", "src": "{DataEngineeringLakehouse}/Files/a"}},
            {"nb_name": "NB_B", "path": "/Workspace/x"}]},
        "target_context": {"kind": scd_type, "business_key_column": "Id", "properties": keys},
        "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": True},
        "logging_context": {"logging_level": "INFO", "log_file_name": "f", **({"log_file_dir": "/l"} if log_dir else {})},
        **({"hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}} if hwm or scd_type == "landing" else {}),
        **({"extensions_context": {"acme.rules": {"x": 1}}} if ext else {}),
    })

VARIANTS = {
    "scd2": {}, "scd2_hwm": {"hwm": True}, "scd2_no_log_dir": {"log_dir": False},
    "scd1_ext": {"scd_type": "scd1", "ext": True}, "dv_satellite_hwm": {"scd_type": "dv_satellite", "hwm": True},
    "dv_link": {"scd_type": "dv_link"}, "landing_no_log_dir": {"scd_type": "landing", "log_dir": False},
}


# Variant -> one JSON string per stage, as json.dumps(payload, default=str, ensure_ascii=False).
GOLDEN: dict[str, list[str]] = {
    'scd2': [
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {"region": "EU", "src": "/de/Files/a"}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd2", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}}',
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd2", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}}',
    ],
    'scd2_hwm': [
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {"region": "EU", "src": "/de/Files/a"}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd2", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}, "hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}}',
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd2", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}, "hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}}',
    ],
    'scd2_no_log_dir': [
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {"region": "EU", "src": "/de/Files/a"}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd2", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f"}}',
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd2", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f"}}',
    ],
    'scd1_ext': [
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "extensions_context": {"acme.rules": {"x": 1}}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {"region": "EU", "src": "/de/Files/a"}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd1", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}}',
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}, "extensions_context": {"acme.rules": {"x": 1}}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "scd1", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {"deleted_flag_column": "scdDeletedFlag", "current_flag_column": "scdCurrentFlag"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}}',
    ],
    'dv_satellite_hwm': [
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {"region": "EU", "src": "/de/Files/a"}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "dv_satellite", "business_key_column": "Id", "source_system_column": "RecordSource", "correlation_id_column": "CorrelationId", "properties": {"deleted_flag_column": "IsDeleted"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}, "hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}}',
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "dv_satellite", "business_key_column": "Id", "source_system_column": "RecordSource", "correlation_id_column": "CorrelationId", "properties": {"deleted_flag_column": "IsDeleted"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}, "hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}}',
    ],
    'dv_link': [
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {"region": "EU", "src": "/de/Files/a"}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "dv_link", "business_key_column": "Id", "source_system_column": "RecordSource", "correlation_id_column": "CorrelationId", "properties": {"deleted_flag_column": "IsDeleted"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}}',
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "dv_link", "business_key_column": "Id", "source_system_column": "RecordSource", "correlation_id_column": "CorrelationId", "properties": {"deleted_flag_column": "IsDeleted"}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f", "log_file_dir": "/l"}}',
    ],
    'landing_no_log_dir': [
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_A"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {"region": "EU", "src": "/de/Files/a"}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "landing", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f"}, "hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}}',
        '{"global_context": {"source_system": "CRM", "staging_table_path": "/ds/Tables/stg__NB_B"}, "extensions_context": {}, "platform_context": {"data_storage_lakehouse_path": "/ds", "data_engineering_lakehouse_path": "/de"}, "staging_context": {}, "runtime_context": {"correlation_id": "c", "pipeline_name": "p", "application_name": "a", "serverless": true}, "target_context": {"kind": "landing", "business_key_column": "Id", "source_system_column": "scdSourceSystem", "correlation_id_column": "scdCorrelationId", "properties": {}}, "logging_context": {"logging_level": "INFO", "log_file_name": "f"}, "hwm_context": {"hwm_column_name": "ts", "hwm_value": "2026-01-01 00:00:00"}}',
    ],
}
