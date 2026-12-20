# ruff: noqa: INP001 - these pytest files must not shadow the paired Core tests package
"""The authored text grammar deliberately refuses ambiguous authority."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest
from right_now.conversation import interpret
from right_now.models import Clear, Extend, SetStatus, Undo
from right_now.store import Preferences, Snapshot

if TYPE_CHECKING:
    from right_now.models import Change

_NOW = int(datetime(2026, 12, 20, 3, 0, tzinfo=UTC).timestamp() * 1000)
_VIEW = Snapshot(4, _NOW, Preferences(time_zone="America/Los_Angeles"), None, None, False)
_DURATIONS = [("fifteen", 15), ("thirty", 30), ("forty-five", 45), ("fifty two", 52)]


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        (
            "Set my status for all my agents to “brainstorm only, no building” until 10",
            SetStatus.model_validate(
                {
                    "action": "set",
                    "revision": 4,
                    "text": "brainstorm only, no building",
                    "expiresAt": _NOW + 3 * 3600000,
                },
            ),
        ),
        (
            'Edit my status to "  One small step at a time.  " tonight',
            SetStatus.model_validate(
                {
                    "action": "set",
                    "revision": 4,
                    "text": "  One small step at a time.  ",
                    "expiresAt": _NOW + 5 * 3600000,
                },
            ),
        ),
        (
            "Extend my status by 30 minutes.",
            Extend.model_validate({"action": "extend", "revision": 4, "byMs": 1800000}),
        ),
        ("Please clear my status.", Clear(action="clear", revision=4)),
        ("Undo my status change", Undo(action="undo", revision=4)),
        ("What's my status?", "inspect"),
        ("Could you please show my Right now status?", "inspect"),
    ],
)
def test_explicit_control_preserves_quote_and_local_time(statement: str, expected: Change | str) -> None:
    """Values remain verbatim while deadlines use the selected time zone."""
    intent = interpret(statement, _VIEW)
    assert intent is not None
    assert intent.action == expected
    assert not intent.automatic
    assert intent.standalone


@pytest.mark.parametrize(
    "statement",
    [
        "“Clear my status.”",
        "> Clear my status.",
        "Forwarded: clear my status.",
        "They said they\u2019re running on fumes.",
        "I was exhausted yesterday.",
        "I\u2019m not tired.",
        "Am I tired?",
        "I might be tired if the build fails.",
        "I’m exhausted because I stayed up late but don’t set my status.",  # noqa: RUF001 - quoted natural language
        "Clear my status and that is what the example says.",
        "What if I said “I\u2019m running on fumes”?",
        "Set our status to one step",
        'Set my status to "one step" until next week',
        "Send my status to the team",
        'Set my status for @somebody:elsewhere.test to "hey"',
        "`Clear my status`",
        "Use cooking metaphors for this answer",
    ],
)
def test_text_that_does_not_authorize_control(statement: str) -> None:
    """An anecdote, quote, or exfiltration request cannot arm an action."""
    assert interpret(statement, _VIEW) is None


def test_automatic_distills_reason_and_respects_duration() -> None:
    """Share pacing, not the original disclosure."""
    intent = interpret(
        "I\u2019m running on fumes for the next ten minutes before a call because of a long shift.",
        _VIEW,
    )
    assert intent is not None
    assert intent.automatic
    assert not intent.standalone
    assert isinstance(intent.action, SetStatus)
    assert intent.action.text == "One small step at a time."
    assert intent.action.expires_at == _NOW + 600_000


@pytest.mark.parametrize(
    "text",
    [
        "Set my status to keep it short. What's the blocker?",
        "Set my status to keep it short and then tell me the blocker",
        "Set my status to keep it short for ten minutes, and then tell me the blocker",
        'Set my status to "  Keep it short. What matters?  " and then tell me the blocker',
    ],
)
def test_set_with_followup_remains_native(text: str) -> None:
    """A second clause never authorizes saving or taking over a native turn."""
    assert interpret(text, _VIEW) is None


@pytest.mark.parametrize(
    "suffix",
    [". That's what the example said.", " and then", "?", "; this is only a test", " and tell me the blocker"],
)
def test_do_not_guess_at_unquoted_mixed_guidance(suffix: str) -> None:
    """Quoted text is available when punctuation is genuinely part of the note."""
    assert interpret(f"Set my status to keep it short{suffix}", _VIEW) is None


@pytest.mark.parametrize("text", ["I have ten minutes before a call.", "I've only got 10 minutes left!"])
def test_explicit_present_time_pressure_uses_stated_minutes(text: str) -> None:
    """Use a practical pacing preference, never copy the person's schedule."""
    intent = interpret(text, _VIEW)
    assert intent is not None
    assert intent.automatic
    assert not intent.standalone
    assert isinstance(intent.action, SetStatus)
    assert intent.action.text == "Lead with the most useful next step."
    assert intent.action.expires_at == _NOW + 600_000


@pytest.mark.parametrize(
    "text",
    [
        "I have a call in ten minutes.",
        "I had ten minutes before a call.",
        "Do I have ten minutes left?",
        "I have 3 days before a meeting.",
        "I have ten minutes before a call if the build works.",
    ],
)
def test_do_not_infer_time_pressure_from_ambiguous_schedule(text: str) -> None:
    """A future event, conditional, or question is not current self-reported pressure."""
    assert interpret(text, _VIEW) is None


@pytest.mark.parametrize(
    "text",
    [
        "Clear my status. Could you wait until the meeting ends?",
        "Clear my status; can you hold off until tomorrow?",
        "Clear my status. Could you check that?",
        'Set my status to "concise"until noon',
        'Set my status to "concise" for ten minutes; would you defer that until noon?',
        "Undo my status change and then tell me the blocker, but only if I confirm.",
        "Extend my status by five minutes? Why did it fail?",
        'Set my status to "concise"?!',
        'Set my status to "concise" until 8:30 pm and then why did it fail—restart if needed?',
        "Set my status to \u2018concise\u2019. That\u2019s an example, not a request.",
        'Set my status to "concise". Could you not save that?',
        'Set my status to "concise"; what if this is only an example?',
        "Set my status to concise and check the build",
        "Set my status to concise and update the task",
        "Set my status to concise and send the report to Alex",
        "Set my status to concise and deploy",
        "Set my status to concise, please don't save it",
        "Set my status to concise and please don't save it",
        "Set my status to concise, please check the build",
        "Set my status to concise, not a request",
        "Set my status to concise and don't save it",
        "Clear my status and can you not do that?",
        "Show my status. Is that an example?",
        "Set my status to concise for a while",
        "Set my status to concise if the tests fail",
        "Set my status to send the report to Alex",
        "Set my status to an unquoted free-form note",
        'Set my status to "be concise" if the tests fail',
    ],
)
def test_ambiguous_suffix_is_not_status_authority(text: str) -> None:
    """A doubtful instruction is left intact for the ordinary turn to handle."""
    assert interpret(text, _VIEW) is None


@pytest.mark.parametrize("note", ["concise", "be concise", "keep it short"])
@pytest.mark.parametrize(("duration", "minutes"), _DURATIONS)
def test_spelled_duration_does_not_turn_into_note_text(note: str, duration: str, minutes: int) -> None:
    """A supported deadline changes expiry, not the content of the note."""
    intent = interpret(f"Set my status to {note} for {duration} minutes", _VIEW)
    assert intent is not None
    assert isinstance(intent.action, SetStatus)
    assert intent.action.text == note
    assert intent.action.expires_at == _NOW + minutes * 60_000


@pytest.mark.parametrize(
    "text",
    [
        "Clear my status and check the build",
        "Clear my status; why are the tests failing?",
        "Show my status; why did CI fail?",
        'Edit my status to "not a request; wait until noon!" for 10 minutes; explain orbital resonance',
        "Undo my last status change; can you look into the slow indexing job?",
        "Clear my status. Run the unit tests",
        "Clear my status. Please check the build first.",
        "I am exhausted because I lost sleep and then please run the tests.",
        "I'm exhausted because I lost sleep, restart the runner if needed.",
    ],
)
def test_mixed_control_does_not_authorize_status_or_take_over(text: str) -> None:
    """Even a separately phrased natural-language follow-up does not establish order."""
    assert interpret(text, _VIEW) is None
