"""Offline scheduling requests with fixed identities and synthetic records."""

from datetime import datetime, timezone
import json
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest

from pyicloud.common.cloudkit import CKRecord
from pyicloud.services.reminders.scheduling import (
    daily_completion_operations,
    date_alarm_operations,
)

_HISTORY = UUID(int=1)
_UTC = ZoneInfo("UTC")


def _reminder() -> CKRecord:
    """Return an open reminder in a synthetic private list."""
    fields = {
        "AllDay": 0,
        "Completed": 0,
        "Deleted": 0,
        "Flagged": 0,
        "Imported": 0,
        "Priority": 0,
    }
    return CKRecord.model_validate({
        "recordName": "Reminder/R",
        "recordType": "Reminder",
        "recordChangeTag": "root",
        "parent": {"recordName": "List/L"},
        "fields": {
            **{key: {"type": "INT64", "value": val} for key, val in fields.items()},
            "TitleDocument": {"type": "STRING", "value": "title"},
            "NotesDocument": {"type": "STRING", "value": "notes"},
            "TimeZone": {"type": "STRING", "value": "UTC"},
            "CreationDate": {"type": "TIMESTAMP", "value": 1700000000000},
            "DueDate": {"type": "TIMESTAMP", "value": 1800000000000},
            "List": {
                "type": "REFERENCE",
                "value": {"recordName": "List/L", "action": "VALIDATE"},
            },
            "ResolutionTokenMap": {
                "type": "STRING",
                "value": json.dumps({
                    "map": {"dueDate": {"counter": 1, "modificationTime": 321}}
                }),
            },
        },
    })


def _daily(count: int) -> tuple[CKRecord, CKRecord]:
    """Return the linked pair for a daily recurrence."""
    raw = _reminder().model_dump(mode="json", exclude_none=True)
    raw["fields"]["RecurrenceRuleIDs"] = {"type": "STRING_LIST", "value": ["D"]}
    rule = CKRecord.model_validate({
        "recordName": "RecurrenceRule/D",
        "recordType": "RecurrenceRule",
        "recordChangeTag": "rule",
        "parent": {"recordName": "Reminder/R"},
        "fields": {
            **{
                key: {"type": "INT64", "value": val}
                for key, val in {
                    "Deleted": 0,
                    "Frequency": 0,
                    "Interval": 1,
                    "OccurrenceCount": count,
                }.items()
            },
            "Reminder": {
                "type": "REFERENCE",
                "value": {"recordName": "Reminder/R", "action": "VALIDATE"},
            },
        },
    })
    return CKRecord.model_validate(raw), rule


def test_daily_advance() -> None:
    """Advance the same reminder and reserve exactly one independent history row."""
    root, rule = _daily(2)
    ops = daily_completion_operations(root, rule, history_id=_HISTORY)
    assert [op.operationType for op in ops] == ["update", "update", "create"]
    assert [op.record.recordChangeTag for op in ops] == ["root", "rule", None]
    master, repeat, history = [
        op.record.model_dump(mode="json", exclude_none=True) for op in ops
    ]
    assert master["fields"]["DueDate"]["value"] == 1800086400000
    assert repeat["fields"]["OccurrenceCount"]["value"] == 1
    assert history["recordName"] == f"Reminder/{_HISTORY}"
    assert history["fields"]["Completed"]["value"] == 1
    assert history["fields"]["DueDate"]["value"] == 1800000000000
    assert "RecurrenceRuleIDs" not in history["fields"]
    assert history["parent"]["recordName"] == "List/L"
    assert history["fields"]["TitleDocument"]["value"] == "title"


def test_final_daily_occurrence() -> None:
    """The last occurrence completes in place, never setting an infinite count."""
    root, rule = _daily(1)
    finish, guard = daily_completion_operations(root, rule, history_id=None)
    assert finish.record.model_dump()["fields"]["Completed"]["value"] == 1
    assert guard.record.model_dump()["fields"]["OccurrenceCount"]["value"] == 1
    with pytest.raises(ValueError, match="History"):
        daily_completion_operations(root, rule, history_id=_HISTORY)


def test_daily_rejections() -> None:
    """Reject unrelated, unversioned and open-ended requests."""
    root, rule = _daily(0)
    with pytest.raises(ValueError, match="finite"):
        daily_completion_operations(root, rule, history_id=_HISTORY)
    root, rule = _daily(2)
    root.recordName = f"Reminder/{_HISTORY}"
    with pytest.raises(ValueError, match="linked"):
        daily_completion_operations(root, rule, history_id=_HISTORY)
    root, rule = _daily(2)
    rule.recordChangeTag = None
    with pytest.raises(ValueError, match="tag"):
        daily_completion_operations(root, rule, history_id=_HISTORY)
    root.fields.pop("List")
    with pytest.raises(ValueError, match="Unsupported"):
        daily_completion_operations(root, rule, history_id=_HISTORY)


def test_date_alarm_lifecycle() -> None:
    """Keep stable identifiers and all versions when moving or detaching."""
    root = _reminder()
    at = datetime(2027, 2, 2, 13, tzinfo=_UTC)
    ops = date_alarm_operations([root], at, alarm_id="A", trigger_id="T")
    assert [op.operationType for op in ops] == ["update", "create", "create"]
    rows = [
        CKRecord.model_validate({
            **op.record.model_dump(mode="json", exclude_none=True),
            "recordChangeTag": "new",
        })
        for op in ops
    ]
    moved = date_alarm_operations(
        rows, at.replace(hour=14), alarm_id="A", trigger_id="T"
    )
    assert all(op.record.recordChangeTag == "new" for op in moved)
    assert moved[1].record.recordName == "Alarm/A"
    detached = date_alarm_operations(rows, None, alarm_id="A", trigger_id="T")
    assert all(
        op.record.model_dump()["fields"]["Deleted"]["value"] == 1 for op in detached[1:]
    )
    assert "DueDate" not in detached[0].record.fields
    with pytest.raises(ValueError, match="linked"):
        date_alarm_operations(rows, None, alarm_id="B", trigger_id="T")
    rows[1].parent = None
    with pytest.raises(ValueError, match="Unrelated"):
        date_alarm_operations(rows, None, alarm_id="A", trigger_id="T")


def test_reject_unsafe_alarm_inputs() -> None:
    """Reject ambiguous identities, missing tokens and floating time."""
    root = _reminder()
    at = datetime(2027, 2, 2, 13, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="named"):
        date_alarm_operations([root], at, alarm_id="A", trigger_id="T")
    with pytest.raises(ValueError, match="Invalid"):
        date_alarm_operations([], None, alarm_id="A", trigger_id="T")
    with pytest.raises(ValueError, match="absent"):
        date_alarm_operations([root], None, alarm_id="A", trigger_id="T")
    with pytest.raises(ValueError, match="single"):
        date_alarm_operations([_daily(2)[0]], None, alarm_id="A", trigger_id="T")
