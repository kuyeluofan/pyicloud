"""Offline scheduling requests with fixed identities and synthetic records."""

import base64
from datetime import datetime, timezone
import json
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest

from pyicloud.common.cloudkit import CKRecord
from pyicloud.services.reminders._protocol import assert_resolution_token_monotonic
from pyicloud.services.reminders._writes import RemindersWriteAPI
from pyicloud.services.reminders.models import (
    RecurrenceFrequency,
    RecurrenceRule,
    Reminder,
    RemindersList,
    UrgentPresentationAlarms,
)
from pyicloud.services.reminders.scheduling import (
    complete_occurrence_operations,
    daily_completion_operations,
    date_alarm_operations,
    is_final_occurrence,
    next_occurrence_due,
    notification_operations,
)
from pyicloud.services.reminders.service import RemindersService

_HISTORY = UUID(int=1)
_UTC = ZoneInfo("UTC")
_SHANGHAI = ZoneInfo("Asia/Shanghai")


def _reminder(
    *,
    due_ms: int = 1800000000000,
    all_day: int = 0,
    tz: str | None = "UTC",
    extra_fields: dict[str, object] | None = None,
) -> CKRecord:
    """Return an open reminder in a synthetic private list."""
    fields: dict[str, object] = {
        "AllDay": {"type": "INT64", "value": all_day},
        "Completed": {"type": "INT64", "value": 0},
        "Deleted": {"type": "INT64", "value": 0},
        "Flagged": {"type": "INT64", "value": 0},
        "Imported": {"type": "INT64", "value": 0},
        "Priority": {"type": "INT64", "value": 0},
        "TitleDocument": {"type": "STRING", "value": "title"},
        "NotesDocument": {"type": "STRING", "value": "notes"},
        "CreationDate": {"type": "TIMESTAMP", "value": 1700000000000},
        "DueDate": {"type": "TIMESTAMP", "value": due_ms},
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
    }
    if tz is not None:
        fields["TimeZone"] = {"type": "STRING", "value": tz}
    if extra_fields:
        fields.update(extra_fields)
    return CKRecord.model_validate({
        "recordName": "Reminder/R",
        "recordType": "Reminder",
        "recordChangeTag": "root",
        "parent": {"recordName": "List/L"},
        "fields": fields,
    })


def _rule(
    *,
    frequency: int = 0,
    interval: int = 1,
    count: int | None = 2,
    extra: dict[str, object] | None = None,
) -> CKRecord:
    """Return a synthetic RecurrenceRule linked to Reminder/R."""
    fields: dict[str, object] = {
        "Deleted": {"type": "INT64", "value": 0},
        "Frequency": {"type": "INT64", "value": frequency},
        "Interval": {"type": "INT64", "value": interval},
        "Reminder": {
            "type": "REFERENCE",
            "value": {"recordName": "Reminder/R", "action": "VALIDATE"},
        },
    }
    if count is not None:
        fields["OccurrenceCount"] = {"type": "INT64", "value": count}
    if extra:
        fields.update(extra)
    return CKRecord.model_validate({
        "recordName": "RecurrenceRule/D",
        "recordType": "RecurrenceRule",
        "recordChangeTag": "rule",
        "parent": {"recordName": "Reminder/R"},
        "fields": fields,
    })


def _daily(count: int) -> tuple[CKRecord, CKRecord]:
    """Return the linked pair for a daily recurrence."""
    raw = _reminder().model_dump(mode="json", exclude_none=True)
    raw["fields"]["RecurrenceRuleIDs"] = {"type": "STRING_LIST", "value": ["D"]}
    return CKRecord.model_validate(raw), _rule(count=count)


def _b64(payload: object) -> str:
    return base64.b64encode(
        json.dumps(payload, separators=(",", ":")).encode()
    ).decode()


def _attached_rows(
    root: CKRecord, due: datetime, *, aid: str = "A", tid: str = "T"
) -> list[CKRecord]:
    ops = notification_operations(
        [root], due, alarm_id=aid, trigger_id=tid, allow_recurring=True
    )
    merged_root = root.model_dump(mode="json", exclude_none=True)
    merged_root["fields"].update(
        ops[0].record.model_dump(mode="json", exclude_none=True)["fields"]
    )
    merged_root["recordChangeTag"] = "tag-0"
    rows = [CKRecord.model_validate(merged_root)]
    for idx, op in enumerate(ops[1:], start=1):
        rows.append(
            CKRecord.model_validate({
                **op.record.model_dump(mode="json", exclude_none=True),
                "recordChangeTag": f"tag-{idx}",
            })
        )
    return rows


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


def test_next_occurrence_all_frequencies() -> None:
    """Compute next due dates across daily, weekly, monthly, yearly and hourly rules."""
    # Daily interval=3, all-day
    base = datetime(2026, 12, 18, 0, 0, tzinfo=timezone.utc)
    nxt = next_occurrence_due(
        base, _rule(frequency=0, interval=3, count=0), all_day=True, zone=None
    )
    assert nxt == datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc)

    # Weekly plain (interval=2)
    t_sh = datetime(2026, 12, 18, 9, 30, tzinfo=_SHANGHAI)  # Friday
    nxt = next_occurrence_due(
        t_sh, _rule(frequency=1, interval=2, count=0), all_day=False, zone=_SHANGHAI
    )
    assert nxt == datetime(2027, 1, 1, 9, 30, tzinfo=_SHANGHAI)

    # Weekly with DaysOfTheWeek (Mon=2, Wed=4, Fri=6), wrap from Fri -> next Mon
    dow = _b64([{"dayOfTheWeek": 2}, {"dayOfTheWeek": 4}, {"dayOfTheWeek": 6}])
    wk_rule = _rule(
        frequency=1,
        interval=1,
        count=0,
        extra={
            "DaysOfTheWeek": {"type": "BYTES", "value": dow},
            "FirstDayOfTheWeek": {"type": "INT64", "value": 2},
        },
    )
    assert next_occurrence_due(
        t_sh, wk_rule, all_day=False, zone=_SHANGHAI
    ) == datetime(2026, 12, 21, 9, 30, tzinfo=_SHANGHAI)
    # Within same week: Mon -> Wed
    mon = datetime(2026, 12, 21, 9, 30, tzinfo=_SHANGHAI)
    assert next_occurrence_due(mon, wk_rule, all_day=False, zone=_SHANGHAI) == datetime(
        2026, 12, 23, 9, 30, tzinfo=_SHANGHAI
    )

    # Monthly plain with month-end clamping (Jan 31 -> Feb 28)
    jan31 = datetime(2027, 1, 31, 10, 0, tzinfo=_SHANGHAI)
    assert next_occurrence_due(
        jan31, _rule(frequency=2, interval=1, count=0), all_day=False, zone=_SHANGHAI
    ) == datetime(2027, 2, 28, 10, 0, tzinfo=_SHANGHAI)

    # Monthly with negative DaysOfTheMonth (-1 = last day of month)
    dom = _b64([-1])
    dom_rule = _rule(
        frequency=2,
        interval=1,
        count=0,
        extra={"DaysOfTheMonth": {"type": "BYTES", "value": dom}},
    )
    feb10 = datetime(2027, 2, 10, 0, 0, tzinfo=timezone.utc)
    assert next_occurrence_due(feb10, dom_rule, all_day=True, zone=None) == datetime(
        2027, 2, 28, 0, 0, tzinfo=timezone.utc
    )
    feb28 = datetime(2027, 2, 28, 0, 0, tzinfo=timezone.utc)
    assert next_occurrence_due(feb28, dom_rule, all_day=True, zone=None) == datetime(
        2027, 3, 31, 0, 0, tzinfo=timezone.utc
    )

    # Monthly with Nth weekday (1st Monday)
    nth = _b64([{"dayOfTheWeek": 2, "weekNumber": 1}])
    nth_rule = _rule(
        frequency=2,
        interval=1,
        count=0,
        extra={"DaysOfTheWeek": {"type": "BYTES", "value": nth}},
    )
    assert next_occurrence_due(
        datetime(2027, 1, 4, 0, 0, tzinfo=timezone.utc),
        nth_rule,
        all_day=True,
        zone=None,
    ) == datetime(2027, 2, 1, 0, 0, tzinfo=timezone.utc)

    # Yearly leap day clamping (2028-02-29 -> 2029-02-28)
    leap = datetime(2028, 2, 29, 0, 0, tzinfo=timezone.utc)
    assert next_occurrence_due(
        leap, _rule(frequency=3, interval=1, count=0), all_day=True, zone=None
    ) == datetime(2029, 2, 28, 0, 0, tzinfo=timezone.utc)

    # Yearly with MonthsOfTheYear
    moy = _b64([3, 9])
    moy_rule = _rule(
        frequency=3,
        interval=1,
        count=0,
        extra={"MonthsOfTheYear": {"type": "BYTES", "value": moy}},
    )
    assert next_occurrence_due(
        datetime(2027, 3, 15, 0, 0, tzinfo=timezone.utc),
        moy_rule,
        all_day=True,
        zone=None,
    ) == datetime(2027, 9, 15, 0, 0, tzinfo=timezone.utc)
    assert next_occurrence_due(
        datetime(2027, 9, 15, 0, 0, tzinfo=timezone.utc),
        moy_rule,
        all_day=True,
        zone=None,
    ) == datetime(2028, 3, 15, 0, 0, tzinfo=timezone.utc)

    # Hourly
    assert next_occurrence_due(
        t_sh, _rule(frequency=4, interval=2, count=0), all_day=False, zone=_SHANGHAI
    ) == datetime(2026, 12, 18, 11, 30, tzinfo=_SHANGHAI)

    with pytest.raises(ValueError, match="timed"):
        next_occurrence_due(
            base, _rule(frequency=4, interval=1, count=0), all_day=True, zone=None
        )


def test_complete_infinite_recurring_with_notification_and_extra_fields() -> None:
    """Advance infinite recurring reminder + linked notification atomically."""
    start = datetime(2026, 12, 25, 14, 0, tzinfo=_SHANGHAI)
    base = _reminder(
        due_ms=int(start.timestamp() * 1000),
        tz="Asia/Shanghai",
        extra_fields={
            "RecurrenceRuleIDs": {"type": "STRING_LIST", "value": ["D"]},
            "FutureAppleField": {"type": "STRING", "value": "keep-me"},
        },
    )
    rows = _attached_rows(base, start)
    rule = _rule(frequency=1, interval=1, count=0)

    ops = complete_occurrence_operations(
        rows[0], rule, history_id=_HISTORY, alarm_rows=rows
    )
    # root, alarm, trigger, history create (no rule update for infinite)
    assert [op.operationType for op in ops] == ["update", "update", "update", "create"]
    master_d, alarm_d, trig_d, hist_d = [
        op.record.model_dump(mode="json", exclude_none=True) for op in ops
    ]
    expected_next = datetime(2027, 1, 1, 14, 0, tzinfo=_SHANGHAI)
    assert master_d["fields"]["DueDate"]["value"] == int(
        expected_next.timestamp() * 1000
    )
    decoded_trig = json.loads(
        base64.b64decode(trig_d["fields"]["DateComponentsData"]["value"]).decode()
    )
    assert (decoded_trig["year"], decoded_trig["month"], decoded_trig["day"]) == (
        2027,
        1,
        1,
    )
    assert decoded_trig["hour"] == 14
    assert alarm_d["fields"]["DueDateResolutionTokenAsNonce"]["value"] > 0
    assert hist_d["fields"]["Completed"]["value"] == 1
    assert hist_d["fields"]["AlarmIDs"]["value"] == []
    assert hist_d["fields"]["FutureAppleField"]["value"] == "keep-me"
    assert "RecurrenceRuleIDs" not in hist_d["fields"]


def test_complete_all_day_recurring_and_end_date_final() -> None:
    """All-day infinite recurrence advances UTC midnight; EndDate stops cleanly."""
    start = datetime(2026, 12, 25, 0, 0, tzinfo=timezone.utc)
    root = _reminder(
        due_ms=int(start.timestamp() * 1000),
        all_day=1,
        tz=None,
        extra_fields={"RecurrenceRuleIDs": {"type": "STRING_LIST", "value": ["D"]}},
    )
    end_rule = _rule(
        frequency=0,
        interval=1,
        count=0,
        extra={
            "EndDate": {
                "type": "TIMESTAMP",
                "value": int(
                    datetime(2026, 12, 25, 23, 59, tzinfo=timezone.utc).timestamp()
                    * 1000
                ),
            }
        },
    )
    final, nxt = is_final_occurrence(root, end_rule)
    assert final is True and nxt is None
    ops = complete_occurrence_operations(root, end_rule, history_id=None)
    assert len(ops) == 1
    assert ops[0].record.model_dump()["fields"]["Completed"]["value"] == 1


def _make_service() -> tuple[RemindersService, MagicMock]:
    session = MagicMock()
    svc = RemindersService("https://example.invalid", session, {"dsid": "123"})
    raw = MagicMock()
    svc._raw = raw  # pylint: disable=protected-access
    svc._reads._get_raw = lambda: raw  # pylint: disable=protected-access
    svc._writes._get_raw = lambda: raw  # pylint: disable=protected-access
    return svc, raw


def test_create_with_caller_reminder_id_and_move_to_list() -> None:
    """create(reminder_id=...) uses caller UUID; move_to_list updates List/parent."""
    svc, raw = _make_service()
    fixed_uuid = "11111111-2222-3333-4444-555555555555"
    created_ck = _reminder()
    created_ck.recordName = f"Reminder/{fixed_uuid}"

    raw.lookup.side_effect = [
        SimpleNamespace(records=[]),  # _manual_list_order_update list lookup
        SimpleNamespace(records=[created_ck]),  # _lookup_created_reminder
    ]
    raw.modify.return_value = SimpleNamespace(
        records=[
            SimpleNamespace(recordName=created_ck.recordName, recordChangeTag="t1")
        ]
    )
    src_list = RemindersList(id="List/L", title="L")
    created = svc.create(src_list, "hello", reminder_id=fixed_uuid)
    assert created.id == f"Reminder/{fixed_uuid}"
    sent_ops = raw.modify.call_args.kwargs["operations"]
    assert sent_ops[0].record.recordName == f"Reminder/{fixed_uuid}"

    # move_to_list within same zone
    moved_ck = created_ck.model_copy(update={"recordChangeTag": "t2"})
    raw.lookup.side_effect = [SimpleNamespace(records=[created_ck])]
    raw.modify.return_value = SimpleNamespace(records=[moved_ck])
    target = RemindersList(id="List/TARGET", title="Target")
    svc.move_to_list(created, target)
    assert created.list_id == "List/TARGET"
    assert created.record_change_tag == "t2"
    move_op = raw.modify.call_args.kwargs["operations"][0]
    assert move_op.record.parent is not None
    assert move_op.record.parent.recordName == "List/TARGET"

    # Cross-zone move rejected
    shared_target = RemindersList(
        id="List/S", title="Shared", scope="shared", zone_name="Other"
    )
    with pytest.raises(ValueError, match="zones"):
        svc.move_to_list(created, shared_target)


def test_service_set_date_notification_and_complete_occurrence() -> None:
    """High-level wrappers orchestrate notifications and recurring completion."""
    svc, raw = _make_service()
    start = datetime(2026, 12, 25, 14, 0, tzinfo=_SHANGHAI)
    base = _reminder(due_ms=int(start.timestamp() * 1000), tz="Asia/Shanghai")
    rem = Reminder(
        id="Reminder/R",
        list_id="List/L",
        title="test",
        record_change_tag="root",
        urgent=UrgentPresentationAlarms(enabled=False, person_id="P1"),
    )

    # Attach standard notification
    raw.lookup.side_effect = [
        SimpleNamespace(records=[base]),
        SimpleNamespace(records=[base]),
    ]
    raw.modify.return_value = SimpleNamespace(
        records=[SimpleNamespace(recordName="Reminder/R", recordChangeTag="t2")]
    )
    updated = svc.set_date_notification(rem, start)
    assert updated.id == "Reminder/R"
    assert len(raw.modify.call_args.kwargs["operations"]) == 3

    # Complete recurring occurrence with linked notification
    rec_base = _reminder(
        due_ms=int(start.timestamp() * 1000),
        tz="Asia/Shanghai",
        extra_fields={"RecurrenceRuleIDs": {"type": "STRING_LIST", "value": ["D"]}},
    )
    rows = _attached_rows(rec_base, start)
    rule = _rule(frequency=0, interval=1, count=0)
    hist_ck = _reminder(due_ms=int(start.timestamp() * 1000), tz="Asia/Shanghai")
    hist_ck.recordName = f"Reminder/{str(_HISTORY).upper()}"
    raw.lookup.side_effect = [
        SimpleNamespace(records=[rows[0]]),
        SimpleNamespace(records=[rule]),
        SimpleNamespace(records=[rows[1]]),
        SimpleNamespace(records=rows),
        SimpleNamespace(records=[rows[0]]),
        SimpleNamespace(records=[hist_ck]),
    ]
    raw.modify.return_value = SimpleNamespace(
        records=[SimpleNamespace(recordName="Reminder/R", recordChangeTag="t3")]
    )
    master, hist = svc.complete_occurrence(rem, history_id=_HISTORY)
    assert master.id == "Reminder/R"
    assert hist is not None and hist.id == hist_ck.recordName
    assert len(raw.modify.call_args.kwargs["operations"]) == 4


def test_scheduling_edge_branches_and_detach_paths() -> None:
    """Cover detach, urgent toggle, all-day notification advancement, and validation."""
    svc, raw = _make_service()
    start = datetime(2026, 12, 25, 0, 0, tzinfo=timezone.utc)
    # All-day recurring reminder with 09:00 notification trigger
    ad_root = _reminder(
        due_ms=int(start.timestamp() * 1000),
        all_day=1,
        tz=None,
        extra_fields={
            "RecurrenceRuleIDs": {"type": "STRING_LIST", "value": ["D"]},
            "AlarmIDs": {"type": "STRING_LIST", "value": ["A"]},
        },
    )
    ad_alarm = CKRecord.model_validate({
        "recordName": "Alarm/A",
        "recordType": "Alarm",
        "recordChangeTag": "a1",
        "parent": {"recordName": "Reminder/R"},
        "fields": {
            "AlarmUID": {"type": "STRING", "value": "A"},
            "TriggerID": {"type": "STRING", "value": "T"},
            "Deleted": {"type": "INT64", "value": 0},
            "Reminder": {
                "type": "REFERENCE",
                "value": {"recordName": "Reminder/R", "action": "VALIDATE"},
            },
        },
    })
    ad_trig = CKRecord.model_validate({
        "recordName": "AlarmTrigger/T",
        "recordType": "AlarmTrigger",
        "recordChangeTag": "t1",
        "parent": {"recordName": "Alarm/A"},
        "fields": {
            "Type": {"type": "STRING", "value": "Date"},
            "Deleted": {"type": "INT64", "value": 0},
            "DateComponentsData": {
                "type": "BYTES",
                "value": _b64({
                    "era": 1,
                    "year": 2026,
                    "month": 12,
                    "day": 25,
                    "hour": 9,
                    "minute": 0,
                }),
            },
            "Alarm": {
                "type": "REFERENCE",
                "value": {"recordName": "Alarm/A", "action": "VALIDATE"},
            },
        },
    })
    ops = complete_occurrence_operations(
        ad_root,
        _rule(frequency=0, interval=1, count=2),
        history_id=_HISTORY,
        alarm_rows=[ad_root, ad_alarm, ad_trig],
    )
    assert len(ops) == 5  # root, alarm, trigger, rule, history
    trig_out = json.loads(
        base64.b64decode(
            ops[2].record.model_dump(mode="json")["fields"]["DateComponentsData"][
                "value"
            ]
        ).decode()
    )
    assert (trig_out["year"], trig_out["month"], trig_out["day"], trig_out["hour"]) == (
        2026,
        12,
        26,
        9,
    )

    # Validation errors on notification_operations and complete_occurrence_operations
    with pytest.raises(ValueError, match="Invalid"):
        notification_operations([], None, alarm_id="A", trigger_id="T")
    with pytest.raises(ValueError, match="single"):
        notification_operations([ad_root], None, alarm_id="A", trigger_id="T")
    with pytest.raises(ValueError, match="absent"):
        notification_operations([_reminder()], None, alarm_id="A", trigger_id="T")
    bad_root = _reminder(extra_fields={"Completed": {"type": "INT64", "value": 1}})
    with pytest.raises(ValueError, match="open"):
        notification_operations([bad_root], None, alarm_id="A", trigger_id="T")
    with pytest.raises(ValueError, match="open"):
        complete_occurrence_operations(bad_root, _rule(), history_id=_HISTORY)

    # Floating timed recurrence (zone=None, all_day=False)
    fl = datetime(2026, 12, 25, 10, 0, tzinfo=timezone.utc)
    assert next_occurrence_due(
        fl, _rule(frequency=0, interval=1, count=0), all_day=False, zone=None
    ) == datetime(2026, 12, 26, 10, 0, tzinfo=timezone.utc)
    # Invalid frequency
    with pytest.raises(ValueError, match="Unsupported"):
        next_occurrence_due(
            fl, _rule(frequency=9, interval=1, count=0), all_day=False, zone=None
        )
    with pytest.raises(ValueError, match="Invalid"):
        next_occurrence_due(
            fl, _rule(frequency=0, interval=0, count=0), all_day=False, zone=None
        )
    # Monthly last weekday (weekNumber=-1) and weekNumber=0
    last_fri = _b64([{"dayOfTheWeek": 6, "weekNumber": -1}])
    assert next_occurrence_due(
        datetime(2027, 1, 29, 0, 0, tzinfo=timezone.utc),
        _rule(
            frequency=2,
            interval=1,
            count=0,
            extra={"DaysOfTheWeek": {"type": "BYTES", "value": last_fri}},
        ),
        all_day=True,
        zone=None,
    ) == datetime(2027, 2, 26, 0, 0, tzinfo=timezone.utc)
    any_mon = _b64([{"dayOfTheWeek": 2, "weekNumber": 0}])
    assert next_occurrence_due(
        datetime(2027, 1, 1, 0, 0, tzinfo=timezone.utc),
        _rule(
            frequency=2,
            interval=1,
            count=0,
            extra={"DaysOfTheWeek": {"type": "BYTES", "value": any_mon}},
        ),
        all_day=True,
        zone=None,
    ) == datetime(2027, 1, 4, 0, 0, tzinfo=timezone.utc)

    # set_date_notification detach & urgent error path
    rem = Reminder(
        id="Reminder/R",
        list_id="List/L",
        title="test",
        record_change_tag="root",
        urgent=UrgentPresentationAlarms(enabled=False, person_id="P1"),
    )
    with pytest.raises(ValueError, match="urgent"):
        svc.set_date_notification(rem, None, urgent=True)
    # Detach when already has no alarm -> no-op read-back
    plain = _reminder()
    raw.lookup.side_effect = [
        SimpleNamespace(records=[plain]),
        SimpleNamespace(records=[plain]),
    ]
    assert svc.set_date_notification(rem, None).id == "Reminder/R"

    # Detach when alarm exists
    raw.lookup.side_effect = [
        SimpleNamespace(records=[ad_root]),
        SimpleNamespace(records=[ad_alarm]),
        SimpleNamespace(records=[ad_root, ad_alarm, ad_trig]),
        SimpleNamespace(records=[plain]),
    ]
    raw.modify.return_value = SimpleNamespace(records=[plain])
    svc.set_date_notification(rem, None, allow_recurring=True)
    assert len(raw.modify.call_args.kwargs["operations"]) == 3

    # move_to_list same list is a no-op
    same_list = RemindersList(id="List/L", title="L")
    raw.modify.reset_mock()
    svc.move_to_list(rem, same_list)
    raw.modify.assert_not_called()

    # Missing record raises LookupError
    raw.lookup.side_effect = [SimpleNamespace(records=[])]
    with pytest.raises(LookupError, match="Missing"):
        svc.complete_occurrence(rem)


def test_delete_recurrence_and_delete_preserve_resolution_token_map() -> None:
    """Deleting a rule or reminder must merge, not wipe, ResolutionTokenMap."""
    svc = RemindersService.__new__(RemindersService)
    raw = MagicMock()
    svc._raw = raw  # pylint: disable=protected-access
    svc._reads = MagicMock()  # pylint: disable=protected-access
    svc._reads._zone_id = None  # pylint: disable=protected-access
    svc._writes = RemindersWriteAPI(  # pylint: disable=protected-access
        get_raw=lambda: raw,
        mapper=MagicMock(),
        logger=MagicMock(),
    )

    def _fake_apis(record: object) -> tuple[object, object]:
        _ = record
        return svc._reads, svc._writes  # pylint: disable=protected-access

    svc._apis_for = _fake_apis  # type: ignore[assignment,method-assign]  # pylint: disable=protected-access

    existing_map = json.dumps({
        "map": {
            "completed": {
                "counter": 7,
                "modificationTime": 1.0,
                "replicaID": "DEV-1",
            },
            "recurrenceRuleIDs": {
                "counter": 4,
                "modificationTime": 1.0,
                "replicaID": "DEV-1",
            },
            "titleDocument": {
                "counter": 3,
                "modificationTime": 1.0,
                "replicaID": "DEV-1",
            },
        }
    })
    existing_rec = CKRecord.model_validate({
        "recordName": "Reminder/R1",
        "recordType": "Reminder",
        "recordChangeTag": "t1",
        "fields": {
            "ResolutionTokenMap": {"type": "STRING", "value": existing_map},
            "RecurrenceRuleIDs": {"type": "STRING_LIST", "value": ["RULE-1"]},
        },
    })
    rem = Reminder(
        id="Reminder/R1",
        list_id="List/L",
        title="t",
        recurrence_rule_ids=["RULE-1"],
        record_change_tag="t1",
    )
    rule_obj = RecurrenceRule(
        id="RecurrenceRule/RULE-1",
        reminder_id="Reminder/R1",
        frequency=RecurrenceFrequency.DAILY,
        record_change_tag="rt1",
    )

    # 1. delete_recurrence_rule keeps completed=7, titleDocument=3, bumps rule -> 5
    raw.lookup.return_value = SimpleNamespace(records=[existing_rec])
    raw.modify.return_value = SimpleNamespace(
        records=[
            CKRecord.model_validate({
                "recordName": "Reminder/R1",
                "recordType": "Reminder",
                "recordChangeTag": "t2",
                "fields": {},
            })
        ]
    )
    svc.delete_recurrence_rule(rem, rule_obj)
    ops = raw.modify.call_args.kwargs["operations"]
    rem_op = next(op for op in ops if op.record.recordName == "Reminder/R1")
    merged = json.loads(rem_op.record.fields["ResolutionTokenMap"].value)["map"]
    assert merged["completed"]["counter"] == 7
    assert merged["titleDocument"]["counter"] == 3
    assert merged["recurrenceRuleIDs"]["counter"] == 5

    # 2. delete() must also preserve existing counters and bump deleted -> 1
    raw.lookup.return_value = SimpleNamespace(records=[existing_rec])
    svc.delete(rem)
    del_op = raw.modify.call_args.kwargs["operations"][0]
    del_merged = json.loads(del_op.record.fields["ResolutionTokenMap"].value)["map"]
    assert del_merged["completed"]["counter"] == 7
    assert del_merged["titleDocument"]["counter"] == 3
    assert del_merged["deleted"]["counter"] == 1


def test_notification_on_all_day_clears_all_day_and_monotonic_guard() -> None:
    """Converting all-day to timed notification clears AllDay and bumps allDay token."""
    all_day_root = _reminder(all_day=1)
    at = datetime(2027, 1, 15, 14, 0, tzinfo=_SHANGHAI)
    ops = notification_operations([all_day_root], at, alarm_id="A1", trigger_id="T1")
    root_fields = ops[0].record.fields
    assert root_fields["AllDay"].value == 0
    tok = json.loads(root_fields["ResolutionTokenMap"].value)["map"]
    assert tok["allDay"]["counter"] >= 1
    assert tok["dueDate"]["counter"] >= 2

    # Monotonic guardrail catches dropped keys and non-advancing counters
    before = json.dumps({
        "map": {
            "completed": {"counter": 5, "modificationTime": 1.0, "replicaID": "D1"},
            "dueDate": {"counter": 3, "modificationTime": 1.0, "replicaID": "D1"},
        }
    })
    dropped = json.dumps({
        "map": {"dueDate": {"counter": 4, "modificationTime": 2.0, "replicaID": "D2"}}
    })
    with pytest.raises(ValueError, match="dropped existing key: completed"):
        assert_resolution_token_monotonic(before, dropped, ["dueDate"])

    stalled = json.dumps({
        "map": {
            "completed": {"counter": 5, "modificationTime": 2.0, "replicaID": "D2"},
            "dueDate": {"counter": 3, "modificationTime": 1.0, "replicaID": "D1"},
        }
    })
    with pytest.raises(ValueError, match="did not advance for completed"):
        assert_resolution_token_monotonic(before, stalled, ["completed"])
