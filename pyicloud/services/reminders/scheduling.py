"""Build atomic writes for a single Reminders date alarm or a finite daily rule.

The caller must validate list ownership, presentation settings and the current
snapshot, persist the operation identities, then send the whole batch atomically.
These builders neither submit requests nor retry them.
"""

from __future__ import annotations

import base64
from collections.abc import Sequence
from datetime import datetime, timedelta
import json
import math
import time
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from pyicloud.common.cloudkit import (
    CKModifyOperation,
    CKRecord,
    CKWriteParent,
    CKWriteRecord,
)

from ._protocol import _merge_resolution_token_map

Fields = dict[str, Any]


def _field(kind: str, value: object) -> Fields:
    return {"type": kind, "value": value}


def _ref(name: str) -> Fields:
    return _field("REFERENCE", {"recordName": name, "action": "VALIDATE"})


def _update(row: CKRecord, fields: Fields) -> CKModifyOperation:
    if not row.recordChangeTag:
        raise ValueError("Missing record change tag")
    return CKModifyOperation(
        operationType="update",
        record=CKWriteRecord(
            recordName=row.recordName,
            recordType=row.recordType,
            recordChangeTag=row.recordChangeTag,
            fields=fields,
        ),
    )


def _child(name: str, parent: str, fields: Fields) -> CKModifyOperation:
    return CKModifyOperation(
        operationType="create",
        record=CKWriteRecord(
            recordName=name,
            recordType=name.split("/")[0],
            parent=CKWriteParent(recordName=parent),
            fields=fields,
        ),
    )


def _changes(root: CKRecord, keys: list[str]) -> Fields:
    old = root.fields.get_value("ResolutionTokenMap")
    if not old or not isinstance(json.loads(old).get("map"), dict):
        raise ValueError("Missing resolution tokens")
    tokens = _merge_resolution_token_map(old, [*keys, "lastModifiedDate"])
    return {
        "LastModifiedDate": _field("TIMESTAMP", int(time.time() * 1000)),
        "ResolutionTokenMap": _field("STRING", tokens),
    }


def _nonce(tokens: str) -> float:
    token = json.loads(tokens)["map"]["dueDate"]
    count = token["counter"]
    modified = token["modificationTime"]
    if (
        not isinstance(count, int)
        or isinstance(count, bool)
        or count < 1
        or not math.isfinite(modified)
        or modified <= 0
    ):
        raise ValueError("Invalid due date token")
    return float(count * 100_000_000_000 + modified)


def _check_alarm(rows: Sequence[CKRecord], aid: str, tid: str) -> None:
    root, alarm, trigger = rows
    if (
        root.fields.get_value("AlarmIDs") != [aid]
        or alarm.recordName != "Alarm/" + aid
        or trigger.recordName != "AlarmTrigger/" + tid
        or alarm.recordType != "Alarm"
        or trigger.recordType != "AlarmTrigger"
        or alarm.fields.get_value("TriggerID") != tid
        or alarm.fields.get_value("AlarmUID") != aid
        or trigger.fields.get_value("Type") != "Date"
    ):
        raise ValueError("Expected one linked date alarm")
    for row, parent in ((alarm, root), (trigger, alarm)):
        if (
            row.fields.get_value("Deleted") != 0
            or not row.parent
            or row.parent.recordName != parent.recordName
            or getattr(row.fields.get_value(parent.recordType), "recordName", None)
            != parent.recordName
        ):
            raise ValueError("Unrelated alarm record")


def _component_data(due: datetime) -> str:
    if not isinstance(due.tzinfo, ZoneInfo) or due.microsecond:
        raise ValueError("Use a named time zone and whole seconds")
    data = {
        "era": 1,
        "year": due.year,
        "month": due.month,
        "day": due.day,
        "hour": due.hour,
        "minute": due.minute,
        "second": due.second,
        "timeZone": {"identifier": due.tzinfo.key},
    }
    return base64.b64encode(json.dumps(data, separators=(",", ":")).encode()).decode()


def date_alarm_operations(
    rows: Sequence[CKRecord], due: datetime | None, *, alarm_id: str, trigger_id: str
) -> list[CKModifyOperation]:
    """Attach, move or detach a date trigger after checking presentation."""
    if len(rows) not in (1, 3) or any(
        not key or "/" in key for key in (alarm_id, trigger_id)
    ):
        raise ValueError("Invalid date alarm input")
    root = rows[0]
    get = root.fields.get_value
    if (
        root.recordType != "Reminder"
        or get("RecurrenceRuleIDs")
        or get("Completed")
        or get("Deleted")
    ):
        raise ValueError("Expected a single open reminder")
    if len(rows) == 3:
        _check_alarm(rows, alarm_id, trigger_id)
    elif get("AlarmIDs") or due is None:
        raise ValueError("Cannot replace an existing alarm or detach an absent one")
    if due is None:
        detach = _changes(root, ["alarmIDs"])
        detach["AlarmIDs"] = _field("STRING_LIST", [])
        return [
            _update(root, detach),
            *[_update(row, {"Deleted": _field("INT64", 1)}) for row in rows[1:]],
        ]
    data = _component_data(due)
    _nonce(get("ResolutionTokenMap"))
    changes = _changes(root, ["dueDate", "timeZone", "alarmIDs"])
    changes.update(
        AlarmIDs=_field("STRING_LIST", [alarm_id]),
        DueDate=_field("TIMESTAMP", int(due.timestamp() * 1000)),
        TimeZone=_field("STRING", getattr(due.tzinfo, "key", None)),
    )
    first = _update(root, changes)
    alarm = {
        "DueDateResolutionTokenAsNonce": _field(
            "DOUBLE", _nonce(changes["ResolutionTokenMap"]["value"])
        )
    }
    trigger = {"DateComponentsData": _field("BYTES", data)}
    if len(rows) == 3:
        return [first, _update(rows[1], alarm), _update(rows[2], trigger)]
    name = "Alarm/" + alarm_id
    alarm.update(
        AlarmUID=_field("STRING", alarm_id),
        TriggerID=_field("STRING", trigger_id),
        Reminder=_ref(root.recordName),
    )
    trigger.update(Type=_field("STRING", "Date"), Alarm=_ref(name))
    for fields in (alarm, trigger):
        fields.update(Deleted=_field("INT64", 0), Imported=_field("INT64", 0))
    return [
        first,
        _child(name, root.recordName, alarm),
        _child("AlarmTrigger/" + trigger_id, name, trigger),
    ]


_RULE_FIELDS = {
    "Frequency",
    "FirstDayOfTheWeek",
    "Interval",
    "OccurrenceCount",
    "Reminder",
    "Imported",
    "Deleted",
}
_COPY_FIELDS = {
    "AllDay",
    "CreationDate",
    "Deleted",
    "DueDate",
    "Flagged",
    "Imported",
    "List",
    "NotesDocument",
    "Priority",
    "TimeZone",
    "TitleDocument",
}
_SERIES_FIELDS = _COPY_FIELDS | {
    "Completed",
    "LastModifiedDate",
    "RecurrenceRuleIDs",
    "ResolutionTokenMap",
}


def _remaining(root: CKRecord, rule: CKRecord) -> int:
    get = root.fields.get_value
    read = rule.fields.get_value
    if (
        root.recordType != "Reminder"
        or get("Completed") != 0
        or get("AllDay") != 0
        or get("Deleted") != 0
        or set(root.fields) - _SERIES_FIELDS
        or not _COPY_FIELDS.issubset(root.fields)
        or not root.parent
        or root.parent.recordName != getattr(get("List"), "recordName", None)
    ):
        raise ValueError("Unsupported daily reminder")
    if (
        rule.recordType != "RecurrenceRule"
        or set(rule.fields) - _RULE_FIELDS
        or get("RecurrenceRuleIDs") != [rule.recordName.removeprefix("RecurrenceRule/")]
        or getattr(read("Reminder"), "recordName", None) != root.recordName
        or not rule.parent
        or rule.parent.recordName != root.recordName
    ):
        raise ValueError("Expected a directly linked rule without selectors")
    count = read("OccurrenceCount")
    if (
        read("Deleted") != 0
        or read("Frequency") != 0
        or read("Interval") != 1
        or not isinstance(count, int)
        or isinstance(count, bool)
        or count < 1
    ):
        raise ValueError("Expected a finite daily rule")
    return count


def daily_completion_operations(
    root: CKRecord, rule: CKRecord, *, history_id: UUID | None
) -> list[CKModifyOperation]:
    """Complete one timed daily occurrence. Retain the last record as completed.

    For a non-final occurrence reserve a fresh history UUID before dispatch.
    The caller must verify both change tags and re-read by exact IDs afterward.
    """
    count = _remaining(root, rule)
    if (count == 1) != (history_id is None):
        raise ValueError("History is required only before the last occurrence")
    completed = {
        "Completed": _field("INT64", 1),
        "CompletionDate": _field("TIMESTAMP", int(time.time() * 1000)),
    }
    rule_change = _update(rule, {"OccurrenceCount": _field("INT64", max(1, count - 1))})
    if history_id is None:
        return [
            _update(
                root, {**_changes(root, ["completed", "completionDate"]), **completed}
            ),
            rule_change,
        ]
    history_name = "Reminder/" + str(history_id).upper()
    if history_name.lower() == root.recordName.lower():
        raise ValueError("History must be distinct")
    zone = ZoneInfo(root.fields.get_value("TimeZone"))
    due = root.fields.get_value("DueDate").astimezone(zone)
    following = due + timedelta(days=1)
    if following.utcoffset() != due.utcoffset() or following.fold or due.fold:
        raise ValueError("Daylight saving transitions require explicit handling")
    advance = _changes(root, ["dueDate"])
    advance["DueDate"] = _field("TIMESTAMP", int(following.timestamp() * 1000))
    raw = root.model_dump(mode="json", exclude_none=True)["fields"]
    history = {key: raw[key] for key in _COPY_FIELDS}
    history.update(_changes(root, ["completed", "completionDate", "recurrenceRuleIDs"]))
    history.update(completed)
    return [
        _update(root, advance),
        rule_change,
        _child(history_name, root.fields.get_value("List").recordName, history),
    ]
