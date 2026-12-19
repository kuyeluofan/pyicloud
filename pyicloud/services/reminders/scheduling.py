"""Build atomic writes for Reminders notifications and recurring completion.

The caller must validate list ownership, presentation settings and the current
snapshot, persist the operation identities, then send the whole batch atomically.
These builders neither submit requests nor retry them.
"""

from __future__ import annotations

import base64
import calendar
from collections.abc import Sequence
from datetime import date, datetime, timedelta, timezone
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


def _advance_trigger_component_data(
    trigger: CKRecord, next_due: datetime, *, all_day: bool
) -> str:
    """Build updated DateComponentsData bytes for a recurring notification trigger."""
    if not all_day and isinstance(next_due.tzinfo, ZoneInfo):
        return _component_data(next_due)
    raw = trigger.fields.get_value("DateComponentsData")
    if isinstance(raw, (bytes, bytearray)):
        decoded = json.loads(raw.decode("utf-8"))
    elif isinstance(raw, str):
        try:
            decoded = json.loads(base64.b64decode(raw).decode("utf-8"))
        except Exception:
            decoded = json.loads(raw)
    else:
        decoded = {}
    if not isinstance(decoded, dict):
        decoded = {}
    updated = dict(decoded)
    updated.setdefault("era", 1)
    updated["year"] = next_due.year
    updated["month"] = next_due.month
    updated["day"] = next_due.day
    if not all_day:
        updated["hour"] = next_due.hour
        updated["minute"] = next_due.minute
        updated["second"] = next_due.second
    return base64.b64encode(
        json.dumps(updated, separators=(",", ":")).encode()
    ).decode()


def date_alarm_operations(
    rows: Sequence[CKRecord], due: datetime | None, *, alarm_id: str, trigger_id: str
) -> list[CKModifyOperation]:
    """Attach, move or detach a date notification trigger."""
    if len(rows) not in (1, 3) or any(
        not key or "/" in key for key in (alarm_id, trigger_id)
    ):
        raise ValueError("Invalid date alarm input")
    root = rows[0]
    get = root.fields.get_value
    if root.recordType != "Reminder" or get("Completed") or get("Deleted"):
        raise ValueError("Expected a single open reminder")
    if get("RecurrenceRuleIDs"):
        raise ValueError("Expected a single open reminder")
    if len(rows) == 3:
        _check_alarm(rows, alarm_id, trigger_id)
    elif get("AlarmIDs") or due is None:
        raise ValueError("Cannot replace an existing alarm or detach an absent one")
    return _build_date_notification_ops(
        rows, due, alarm_id=alarm_id, trigger_id=trigger_id
    )


def _build_date_notification_ops(
    rows: Sequence[CKRecord], due: datetime | None, *, alarm_id: str, trigger_id: str
) -> list[CKModifyOperation]:
    """Internal builder shared by single and recurring date notification writes."""
    root = rows[0]
    get = root.fields.get_value
    if due is None:
        detach = _changes(root, ["alarmIDs"])
        detach["AlarmIDs"] = _field("STRING_LIST", [])
        return [
            _update(root, detach),
            *[_update(row, {"Deleted": _field("INT64", 1)}) for row in rows[1:]],
        ]
    data = _component_data(due)
    _nonce(get("ResolutionTokenMap"))
    changes = _changes(root, ["dueDate", "timeZone", "allDay", "alarmIDs"])
    changes.update(
        AlarmIDs=_field("STRING_LIST", [alarm_id]),
        AllDay=_field("INT64", 0),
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


def notification_operations(
    rows: Sequence[CKRecord],
    due: datetime | None,
    *,
    alarm_id: str,
    trigger_id: str,
    allow_recurring: bool = False,
) -> list[CKModifyOperation]:
    """Attach, move, or detach a date notification trigger on a reminder."""
    if len(rows) not in (1, 3) or any(
        not key or "/" in key for key in (alarm_id, trigger_id)
    ):
        raise ValueError("Invalid notification input")
    root = rows[0]
    get = root.fields.get_value
    if root.recordType != "Reminder" or get("Completed") or get("Deleted"):
        raise ValueError("Expected an open reminder")
    if not allow_recurring and get("RecurrenceRuleIDs"):
        raise ValueError("Expected a single open reminder")
    if len(rows) == 3:
        _check_alarm(rows, alarm_id, trigger_id)
    elif get("AlarmIDs") or due is None:
        raise ValueError(
            "Cannot replace an existing notification or detach an absent one"
        )
    return _build_date_notification_ops(
        rows, due, alarm_id=alarm_id, trigger_id=trigger_id
    )


def _decode_json_field(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        if not value:
            return None
        return json.loads(value.decode("utf-8"))
    if isinstance(value, str):
        if not value:
            return None
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return json.loads(base64.b64decode(value).decode("utf-8"))
    return value


def _add_months(year: int, month: int, delta: int) -> tuple[int, int]:
    total = (year * 12 + (month - 1)) + delta
    return divmod(total, 12)[0], divmod(total, 12)[1] + 1


def _apple_to_py_weekday(apple_wd: int) -> int:
    """Apple 1=Sun, 2=Mon, ..., 7=Sat -> Python 0=Mon, ..., 6=Sun."""
    if not 1 <= apple_wd <= 7:
        raise ValueError(f"Invalid Apple weekday: {apple_wd}")
    return (apple_wd - 2) % 7


def _nth_weekday_of_month(
    year: int, month: int, py_wd: int, week_num: int
) -> date | None:
    days_in_month = calendar.monthrange(year, month)[1]
    matches = [
        date(year, month, d)
        for d in range(1, days_in_month + 1)
        if date(year, month, d).weekday() == py_wd
    ]
    if week_num > 0:
        idx = week_num - 1
        return matches[idx] if idx < len(matches) else None
    if week_num < 0:
        idx = len(matches) + week_num
        return matches[idx] if 0 <= idx < len(matches) else None
    return None


def _next_weekly_date(
    current: date, interval: int, days_of_week: list[dict[str, Any]], first_dow: int
) -> date:
    if not days_of_week:
        return current + timedelta(days=7 * interval)
    py_weekdays = sorted({
        _apple_to_py_weekday(int(entry["dayOfTheWeek"])) for entry in days_of_week
    })
    # Apple FirstDayOfTheWeek: 0/1 = Sun (py 6), 2 = Mon (py 0), ..., 7 = Sat (py 5)
    week_start_py = 6 if first_dow in (0, 1) else _apple_to_py_weekday(first_dow)
    offset_in_week = (current.weekday() - week_start_py) % 7
    week_start = current - timedelta(days=offset_in_week)
    for delta in range(offset_in_week + 1, 7):
        candidate = week_start + timedelta(days=delta)
        if candidate.weekday() in py_weekdays:
            return candidate
    next_week_start = week_start + timedelta(days=7 * interval)
    for delta in range(7):
        candidate = next_week_start + timedelta(days=delta)
        if candidate.weekday() in py_weekdays:
            return candidate
    raise ValueError("Unable to compute next weekly occurrence")


def _resolve_month_days(year: int, month: int, days_of_month: list[int]) -> list[date]:
    max_day = calendar.monthrange(year, month)[1]
    resolved: set[date] = set()
    for raw in days_of_month:
        d = int(raw)
        if d > 0:
            resolved.add(date(year, month, min(d, max_day)))
        elif d < 0:
            target = max_day + 1 + d
            if 1 <= target <= max_day:
                resolved.add(date(year, month, target))
    return sorted(resolved)


def _next_monthly_date(
    current: date,
    interval: int,
    days_of_month: list[int],
    days_of_week: list[dict[str, Any]],
) -> date:
    if days_of_month:
        for candidate in _resolve_month_days(
            current.year, current.month, days_of_month
        ):
            if candidate > current:
                return candidate
        ny, nm = _add_months(current.year, current.month, interval)
        candidates = _resolve_month_days(ny, nm, days_of_month)
        if candidates:
            return candidates[0]
    if days_of_week:
        for step in range(0, 24):
            ny, nm = _add_months(current.year, current.month, interval * step)
            weekday_candidates: list[date] = []
            for entry in days_of_week:
                py_wd = _apple_to_py_weekday(int(entry["dayOfTheWeek"]))
                wn = int(entry.get("weekNumber", 0))
                if wn != 0:
                    found = _nth_weekday_of_month(ny, nm, py_wd, wn)
                    if found is not None:
                        weekday_candidates.append(found)
                else:
                    max_day = calendar.monthrange(ny, nm)[1]
                    weekday_candidates.extend(
                        date(ny, nm, d)
                        for d in range(1, max_day + 1)
                        if date(ny, nm, d).weekday() == py_wd
                    )
            for candidate in sorted(set(weekday_candidates)):
                if candidate > current:
                    return candidate
        raise ValueError("Unable to compute next monthly weekday occurrence")
    ny, nm = _add_months(current.year, current.month, interval)
    max_day = calendar.monthrange(ny, nm)[1]
    return date(ny, nm, min(current.day, max_day))


def _next_yearly_date(current: date, interval: int, months_of_year: list[int]) -> date:
    if months_of_year:
        months = sorted({int(m) for m in months_of_year if 1 <= int(m) <= 12})
        for m in months:
            max_day = calendar.monthrange(current.year, m)[1]
            candidate = date(current.year, m, min(current.day, max_day))
            if candidate > current:
                return candidate
        ny = current.year + interval
        m = months[0]
        max_day = calendar.monthrange(ny, m)[1]
        return date(ny, m, min(current.day, max_day))
    ny = current.year + interval
    max_day = calendar.monthrange(ny, current.month)[1]
    return date(ny, current.month, min(current.day, max_day))


def next_occurrence_due(
    due: datetime,
    rule: CKRecord,
    *,
    all_day: bool,
    zone: ZoneInfo | None,
) -> datetime:
    """Compute the next occurrence timestamp for an Apple Reminders RecurrenceRule."""
    read = rule.fields.get_value
    freq = read("Frequency")
    interval = read("Interval")
    if (
        not isinstance(freq, int)
        or isinstance(freq, bool)
        or not isinstance(interval, int)
        or isinstance(interval, bool)
        or interval < 1
    ):
        raise ValueError("Invalid recurrence frequency or interval")

    if freq == 4:  # HOURLY
        if all_day:
            raise ValueError("Hourly recurrence requires a timed due date")
        local = (
            due.astimezone(zone) if zone is not None else due.astimezone(timezone.utc)
        )
        return local + timedelta(hours=interval)

    local = (
        due.astimezone(timezone.utc)
        if all_day or zone is None
        else due.astimezone(zone)
    )
    current_date = local.date()

    days_of_week = _decode_json_field(read("DaysOfTheWeek")) or []
    days_of_month = _decode_json_field(read("DaysOfTheMonth")) or []
    months_of_year = _decode_json_field(read("MonthsOfTheYear")) or []
    first_dow = read("FirstDayOfTheWeek")
    first_dow_int = (
        int(first_dow)
        if isinstance(first_dow, int) and not isinstance(first_dow, bool)
        else 0
    )

    if freq == 0:  # DAILY
        next_date = current_date + timedelta(days=interval)
    elif freq == 1:  # WEEKLY
        next_date = _next_weekly_date(
            current_date, interval, days_of_week, first_dow_int
        )
    elif freq == 2:  # MONTHLY
        next_date = _next_monthly_date(
            current_date, interval, days_of_month, days_of_week
        )
    elif freq == 3:  # YEARLY
        next_date = _next_yearly_date(current_date, interval, months_of_year)
    else:
        raise ValueError(f"Unsupported recurrence frequency: {freq}")

    if all_day:
        return datetime(
            next_date.year, next_date.month, next_date.day, 0, 0, 0, tzinfo=timezone.utc
        )
    if zone is not None:
        return datetime(
            next_date.year,
            next_date.month,
            next_date.day,
            local.hour,
            local.minute,
            local.second,
            tzinfo=zone,
        )
    return datetime(
        next_date.year,
        next_date.month,
        next_date.day,
        local.hour,
        local.minute,
        local.second,
        tzinfo=timezone.utc,
    )


_HISTORY_EXCLUDE_FIELDS = {
    "AlarmIDs",
    "Completed",
    "CompletionDate",
    "DueDateDeltaAlertsChecksum",
    "DueDateDeltaAlertsData",
    "LastModifiedDate",
    "RecurrenceRuleIDs",
    "ResolutionTokenMap",
    "UrgentPresentationAlarmsAsData",
    "UrgentPresentationAlarmsChecksum",
}


def is_final_occurrence(root: CKRecord, rule: CKRecord) -> tuple[bool, datetime | None]:
    """Determine whether completing ``root`` ends the series, and next due."""
    get = root.fields.get_value
    read = rule.fields.get_value
    due = get("DueDate")
    if not isinstance(due, datetime):
        raise ValueError("Recurring reminder is missing DueDate")
    all_day = bool(get("AllDay"))
    tz_name = get("TimeZone")
    zone = (
        ZoneInfo(tz_name)
        if (not all_day and isinstance(tz_name, str) and tz_name)
        else None
    )

    count = read("OccurrenceCount")
    if count is not None and (
        not isinstance(count, int) or isinstance(count, bool) or count < 0
    ):
        raise ValueError("Invalid OccurrenceCount on recurrence rule")
    if count == 1:
        return True, None

    next_due = next_occurrence_due(due, rule, all_day=all_day, zone=zone)
    end_date = read("EndDate")
    if isinstance(end_date, datetime) and next_due > end_date:
        return True, None
    return False, next_due


def complete_occurrence_operations(
    root: CKRecord,
    rule: CKRecord,
    *,
    history_id: UUID | None,
    alarm_rows: Sequence[CKRecord] = (),
) -> list[CKModifyOperation]:
    """Complete one occurrence of a recurring reminder (infinite or finite).

    Supports daily/weekly/monthly/yearly/hourly rules, all-day and timed due dates,
    and optional linked date notifications (``alarm_rows = (root, alarm, trigger)``).
    For non-final occurrences, reserve a fresh ``history_id`` UUID before dispatch.
    """
    get = root.fields.get_value
    read = rule.fields.get_value
    if (
        root.recordType != "Reminder"
        or get("Completed")
        or get("Deleted")
        or not root.parent
        or root.parent.recordName != getattr(get("List"), "recordName", None)
    ):
        raise ValueError("Expected an open reminder linked to its list")
    rule_uuid = rule.recordName.removeprefix("RecurrenceRule/")
    if (
        rule.recordType != "RecurrenceRule"
        or read("Deleted") != 0
        or rule_uuid not in (get("RecurrenceRuleIDs") or [])
        or getattr(read("Reminder"), "recordName", None) != root.recordName
        or not rule.parent
        or rule.parent.recordName != root.recordName
    ):
        raise ValueError("Expected a directly linked active recurrence rule")

    final, next_due = is_final_occurrence(root, rule)
    if final != (history_id is None):
        raise ValueError("History is required only before the last occurrence")

    count = read("OccurrenceCount")
    finite = isinstance(count, int) and not isinstance(count, bool) and count > 0
    completed = {
        "Completed": _field("INT64", 1),
        "CompletionDate": _field("TIMESTAMP", int(time.time() * 1000)),
    }

    if final:
        ops: list[CKModifyOperation] = [
            _update(
                root, {**_changes(root, ["completed", "completionDate"]), **completed}
            )
        ]
        if finite:
            ops.append(_update(rule, {"OccurrenceCount": _field("INT64", 1)}))
        return ops

    assert history_id is not None and next_due is not None
    history_name = "Reminder/" + str(history_id).upper()
    if history_name.lower() == root.recordName.lower():
        raise ValueError("History must be distinct")

    all_day = bool(get("AllDay"))
    advance = _changes(root, ["dueDate"])
    advance["DueDate"] = _field("TIMESTAMP", int(next_due.timestamp() * 1000))

    ops = [_update(root, advance)]
    if alarm_rows:
        if len(alarm_rows) != 3 or alarm_rows[0].recordName != root.recordName:
            raise ValueError("alarm_rows must be (root, alarm, trigger)")
        aid = alarm_rows[1].recordName.removeprefix("Alarm/")
        tid = alarm_rows[2].recordName.removeprefix("AlarmTrigger/")
        _check_alarm(alarm_rows, aid, tid)
        alarm_update = {
            "DueDateResolutionTokenAsNonce": _field(
                "DOUBLE", _nonce(advance["ResolutionTokenMap"]["value"])
            )
        }
        trigger_update = {
            "DateComponentsData": _field(
                "BYTES",
                _advance_trigger_component_data(
                    alarm_rows[2], next_due, all_day=all_day
                ),
            )
        }
        ops.extend([
            _update(alarm_rows[1], alarm_update),
            _update(alarm_rows[2], trigger_update),
        ])

    if finite:
        ops.append(
            _update(rule, {"OccurrenceCount": _field("INT64", max(1, count - 1))})
        )

    raw = root.model_dump(mode="json", exclude_none=True)["fields"]
    history: Fields = {
        key: val for key, val in raw.items() if key not in _HISTORY_EXCLUDE_FIELDS
    }
    history["AlarmIDs"] = _field("STRING_LIST", [])
    history.update(
        _changes(root, ["completed", "completionDate", "recurrenceRuleIDs", "alarmIDs"])
    )
    history.update(completed)
    ops.append(_child(history_name, get("List").recordName, history))
    return ops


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

    Kept for strict backwards compatibility with the Round 8 finite-daily contract.
    For general recurring reminders (infinite, weekly/monthly/yearly, all-day, or
    with attached date notifications), use ``complete_occurrence_operations``.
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
