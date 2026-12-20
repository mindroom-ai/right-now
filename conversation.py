"""Recognize direct commands and a few unambiguous present-tense cues without sending the source to a classifier."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, time, timedelta
from typing import TYPE_CHECKING, Literal
from zoneinfo import ZoneInfo

from .models import MAX_MS, Clear, Extend, SetStatus, Undo

if TYPE_CHECKING:
    from .models import Change
    from .store import Snapshot

_I = re.IGNORECASE
_COUNTS = {
    word: count
    for count, word in enumerate(
        [
            "zero",
            "one",
            "two",
            "three",
            "four",
            "five",
            "six",
            "seven",
            "eight",
            "nine",
            "ten",
            "eleven",
            "twelve",
            "thirteen",
            "fourteen",
            "fifteen",
            "sixteen",
            "seventeen",
            "eighteen",
            "nineteen",
        ],
    )
}
_TENS = {
    word: tens * 10
    for tens, word in enumerate(["twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety"], 2)
}
_WORD_COUNT = rf"(?:{'|'.join(_TENS)})(?:[- ](?:{'|'.join(list(_COUNTS)[1:10])}))?|{'|'.join(_COUNTS)}"
_PACING = "Lead with the most useful next step."
_PERIOD = rf"(?P<count>[0-9]{{1,4}}|{_WORD_COUNT})\s*(?P<unit>minutes?|mins?|m|hours?|hrs?|h|days?|d)"
_FOR = rf"for\s+(?:the\s+next\s+)?{_PERIOD}"
_CLOCK = r"(?P<hour>[0-9]{1,2})(?::(?P<minute>[0-9]{2}))?\s*(?P<meridiem>am|pm)?"
_SET = re.compile(r"(?:set|edit|change) my (?:right now )?status(?: for all my agents)?(?: to |:\s*)", _I)
_QUOTED = re.compile(r"""(?:"([^"]*)"|“([^”]*)”|'([^']*)'|\u2018([^\u2019]*)\u2019)""")
_EXTEND = re.compile(rf"extend my status(?: by)?\s+{_PERIOD}", _I)
_CLEAR = re.compile(r"(?:clear|remove) my (?:right now )?status", _I)
_UNDO = re.compile(r"undo (?:my (?:last )?status change|(?:the )?(?:last )?status (?:change|update))", _I)
_INSPECT = re.compile(r"(?:what(?:'s| is)|show(?: me)?|tell me) my (?:current )?(?:right now )?status", _I)
_SHORT_NOTE = re.compile(
    rf"(?P<note>(?:be )?(?:concise|brief)|keep it (?:short|brief))(?: (?P<duration>{_FOR}|tonight|until (?:tonight|{_CLOCK})))?",
    _I,
)
_AUTO = re.compile(
    rf"I(?:['\u2019]m| am) (?P<cue>running on fumes|exhausted|tired|overwhelmed|short on time|in a rush)"
    rf"(?: (?:right now|today))?(?: (?P<duration>{_FOR}|tonight|until {_CLOCK}))?"
    r"(?: (?:before|until) (?:a|my|the) (?:call|meeting))?(?: because (?P<reason>[^.,:;!?\r\n\u2013\u2014]{1,200}))?[.!]?",
    _I,
)

_TIME_PRESSURE = re.compile(
    rf"(?:I (?:only |just )?have(?: only| just)?|I['\u2019]ve (?:only |just )?got) {_PERIOD}"
    r" (?:left|(?:before|until) (?:a|my|the) (?:call|meeting))[.!]?",
    _I,
)
_AUTO_VETO = re.compile(r"\b(?:status|and|or|then|but|unless|if|maybe|please|don['\u2019]t)\b", _I)


@dataclass(frozen=True, slots=True)
class Intent:
    """One direct action, inspect, or an empty-slot proposal, never permission to execute it."""

    action: Change | Literal["inspect"] = field(repr=False)
    automatic: bool = False

    @property
    def standalone(self) -> bool:
        """Only a control without a substantive follow-up can replace the native turn."""
        return not self.automatic


def _period(match: re.Match[str]) -> int:
    count, unit = match["count"].lower(), match["unit"].lower()[0]
    lead, _, ones = count.replace("-", " ").partition(" ")
    number = int(count) if count.isdecimal() else _TENS.get(lead, _COUNTS.get(lead, 0)) + _COUNTS.get(ones, 0)
    return number * {"m": 60_000, "h": 3600_000, "d": 86400_000}[unit]


def _expiry(tail: str, snapshot: Snapshot) -> int | None:
    if not tail:
        return None
    if match := re.fullmatch(_FOR, tail, _I):
        return snapshot.server_now + _period(match)
    zone = ZoneInfo(snapshot.preferences.time_zone)
    now = datetime.fromtimestamp(snapshot.server_now / 1000, zone)
    if tail.casefold() in {"tonight", "until tonight"}:
        clocks = (datetime.combine(now.date() + timedelta(days=1), time()),)
    elif match := re.fullmatch(rf"until {_CLOCK}", tail, _I):
        hour, minute, meridiem = int(match["hour"]), int(match["minute"] or 0), (match["meridiem"] or "").lower()
        if meridiem and not 1 <= hour <= 12:
            raise ValueError
        hours = (hour % 12 + (12 if meridiem == "pm" else 0),) if meridiem else (hour,)
        if not meridiem and 1 <= hour <= 12:
            hours = (hour % 12, hour % 12 + 12)
        clocks = tuple(
            datetime.combine(day, time(h, minute))
            for day in (now.date(), now.date() + timedelta(days=1))
            for h in hours
        )
    else:
        raise ValueError
    for clock in clocks:
        if clock <= now.replace(tzinfo=None):
            continue
        local = clock.replace(tzinfo=zone)
        if (
            local.utcoffset() != local.replace(fold=1).utcoffset()
            or local.astimezone(UTC).astimezone(zone).replace(tzinfo=None) != clock
        ):
            raise ValueError  # A missing/repeated local time needs an explicit choice.
        return int(local.timestamp() * 1000)
    raise ValueError


def _set(
    value: str,
    end: int | None,
    snapshot: Snapshot,
    *,
    automatic: bool = False,
) -> Intent:
    if end is not None and not snapshot.server_now < end <= snapshot.server_now + MAX_MS:
        raise ValueError
    change = SetStatus.model_validate({"action": "set", "revision": snapshot.revision, "text": value, "expiresAt": end})
    return Intent(change, automatic)


def _sentence(text: str, *, question: bool) -> str:
    return re.sub(r"[.!?]$" if question else r"[.!]$", "", text).strip()


def _set_intent(text: str, snapshot: Snapshot, *, question: bool) -> Intent:
    if quote := _QUOTED.match(text):
        note = next(part for part in quote.groups() if part is not None)
        tail = text[quote.end() :]
        if tail and tail[0].isalnum():
            raise ValueError
        return _set(note, _expiry(_sentence(tail, question=question), snapshot), snapshot)
    if match := _SHORT_NOTE.fullmatch(_sentence(text, question=question)):
        return _set(match["note"], _expiry(match["duration"] or "", snapshot), snapshot)
    raise ValueError  # Arbitrary status text needs quotes or the editor.


def _explicit(command: str, snapshot: Snapshot, *, question: bool) -> Intent | None:
    if set_command := _SET.match(command):
        return _set_intent(command[set_command.end() :], snapshot, question=question)
    revision = snapshot.revision
    normalized = command.replace("\u2019", "'")
    body = _sentence(normalized, question=question)
    if _CLEAR.fullmatch(body):
        return Intent(Clear(action="clear", revision=revision))
    if _UNDO.fullmatch(body):
        return Intent(Undo(action="undo", revision=revision))
    if _INSPECT.fullmatch(_sentence(normalized, question=True)):
        return Intent("inspect")
    if match := _EXTEND.fullmatch(body):
        return Intent(Extend.model_validate({"action": "extend", "revision": revision, "byMs": _period(match)}))
    return None


def _automatic(text: str, snapshot: Snapshot) -> Intent | None:
    if (pressure := _TIME_PRESSURE.fullmatch(text)) and 0 < _period(pressure) <= 60 * 60_000:
        return _set(_PACING, snapshot.server_now + _period(pressure), snapshot, automatic=True)
    if auto := _AUTO.fullmatch(text):
        if auto["reason"] and _AUTO_VETO.search(auto["reason"]):
            return None
        guidance = _PACING if auto["cue"].casefold() in {"short on time", "in a rush"} else "One small step at a time."
        return _set(guidance, _expiry(auto["duration"] or "", snapshot), snapshot, automatic=True)
    return None


def interpret(text: str, snapshot: Snapshot) -> Intent | None:
    """Read only this admitted original; quoted values do not make quoted commands authoritative."""
    text = text.strip()
    if not 0 < len(text) <= 2500 or "\x00" in text:
        return None
    try:
        prefix = re.match(r"^(?:(can|could|would) you +)?(?:please +)?", text, _I)
        assert prefix is not None
        if intent := _explicit(text[prefix.end() :], snapshot, question=prefix[1] is not None):
            return intent
        return _automatic(text, snapshot)
    except ValueError:
        return None
