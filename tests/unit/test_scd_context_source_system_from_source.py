from __future__ import annotations

from spark_quick_start.orchestration.models import TargetContext


def test_source_system_from_source_defaults_to_false():
    ctx = TargetContext({'kind': 'scd2', 'business_key_column': 'id', 'properties': {}})
    assert ctx.source_system_from_source is False


def test_source_system_from_source_can_be_set_true():
    ctx = TargetContext({'kind': 'scd2',
                      'business_key_column': 'id',
                      'source_system_from_source': True,
                      'properties': {}})
    assert ctx.source_system_from_source is True


def test_source_system_from_source_false_explicit():
    ctx = TargetContext({'kind': 'scd2',
                      'business_key_column': 'id',
                      'source_system_from_source': False,
                      'properties': {}})
    assert ctx.source_system_from_source is False
