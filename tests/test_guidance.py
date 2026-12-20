# ruff: noqa: INP001 - these pytest files must not shadow the paired Core tests package
"""Small boundaries exercised in addition to the loaded plugin's end-to-end cases."""

from __future__ import annotations

import json

import pytest
from right_now.guidance import (
    adaptation_prompt,
    classification_prompt,
    discussion_answer,
    discussion_only,
    private_prose,
    rendition,
)
from right_now.store import StoredStatus

_STATUS = StoredStatus(text="brainstorm only, no building", setter_destination=None, created_at=1000, expires_at=120000)


@pytest.mark.parametrize(
    "question",
    [
        "Draft a message to Alex",
        "Could you draft a message to Alex?",
        "Actually, please run the tests now.",
        "Can you run the tests?",
        "Build it.",
        "Explain `run.sh`.",
        "Be exhaustive for this answer.",
        "Did https://example.test come up?",
        "What is my status? Why did it fail?",
        "What could be clearer in this draft?\nPasted text goes here.",
    ],
)
def test_obvious_native_forms_do_not_need_classification(question: str) -> None:
    """Leave outright action commands, rich inputs and explicit overrides native without a helper."""
    assert classification_prompt(question) is None


def test_discussion_preference_does_not_claim_by_itself() -> None:
    """Preferences open the classifier gate without authorizing a fixed reply."""
    assert discussion_only(_STATUS.text)
    assert not discussion_only("Use short answers.")


def test_adaptation_serializes_only_question_answer_note_and_age() -> None:
    """The second call carries authorized presentation data, not history or tools."""
    prompt = adaptation_prompt(_STATUS, 61_000, "Why did it stop?", "The build ran out of memory.")
    assert json.loads(prompt) == {
        "question": "Why did it stop?",
        "answer": "The build ran out of memory.",
        "note": _STATUS.text,
        "age_minutes": 1,
    }


@pytest.mark.parametrize(
    "question",
    [
        "What is the product of seventeen and twenty-three, stated in digits in one short sentence without repeating the operands?",
        "What books should I read about growing orchids?",
        "Could you recommend some reading on urban planning?",
        "What should I do when I feel burned out?",
        "Please explain why the sky looks red at sunset.",
        "Why does a paper kite stay aloft?",
        "Why does a paper kite stay aloft, and how do its shape, tail, and bridle each help it fly steadily?",
        "How can I calculate the product of seventeen and twenty-three by hand in a plain prose worked example of about 120 words with the result in digits?",
        "Who discovered pulsars?",
        "Where do monarch butterflies spend the winter?",
        "When does the last frost usually occur in Halifax?",
        "What does checksum mean in plain language?",
        "Please explain redshift using an analogy.",
        "Can you explain what a mutex is?",
        "What is 17 \u00d7 23, in digits?",
        "What is one plus fourteen in digits for the practice exercise?",
        "Could you recommend two books about garden design?",
        "How should I choose a running shoe?",
        "Can you look into the build?",
        "Why did the database replication lag spike overnight?",
        "Why did the announcement arrive late?",
        "Explain why the email service queues messages.",
        "How do you calculate a weighted average?",
    ],
)
def test_general_owner_questions_reach_semantic_veto(question: str) -> None:
    """A varied question needs no vocabulary of topics or answer formats to be considered."""
    expected = json.dumps({"question": question}, ensure_ascii=False, separators=(",", ":"))
    assert classification_prompt(question) == expected


@pytest.mark.parametrize(
    "answer",
    ["Hi Alex, the release is delayed.", "Subject: Release delay\nThe ship date moved.", "Alex,\nWe need more time."],
)
def test_recipient_facing_answer_is_not_rewritten(answer: str) -> None:
    """An otherwise personal question does not make correspondence safe to re-present."""
    assert not private_prose(answer)
    assert discussion_answer(answer) is None
    assert rendition(answer, "We need more test coverage.") is None


@pytest.mark.parametrize(
    "answer",
    ["Inspect `settings.json`.", "See [the guide](https://example.test).", "- [ ] Original item\n\nExplanation."],
)
def test_native_markup_is_not_private_prose(answer: str) -> None:
    """Do not duplicate native interactive blocks in the replaceable suffix."""
    assert not private_prose(answer)
    assert rendition(answer, "Plain fallback.") is None


@pytest.mark.parametrize(
    ("text", "accepted"),
    [
        pytest.param(
            "Quick check: at 08:15 the reading was 1,250.00 and the repeat was 1,250.00.",
            True,
            id="preserved",
        ),
        pytest.param(
            "Quick check: at 08:15 the reading was 1250.00 and the repeat was 1,250.00.",
            False,
            id="notation",
        ),
        pytest.param("Quick check: at 08:15 the reading was 1,250.00.", False, id="missing-repeat"),
        pytest.param("At 08:15, 1,250.00 appeared twice: 1,250.00 and 1,250.00.", False, id="extra-repeat"),
        pytest.param("At 08:15 in room 4, the reading was 1,250.00 and the repeat was 1,250.00.", False, id="extra"),
        pytest.param("1. At 08:15 the reading was 1,250.00 and the repeat was 1,250.00.", False, id="list-marker"),
    ],
)
def test_rendition_preserves_exact_numeric_tokens(text: str, accepted: bool) -> None:
    """Styling can reorder the same tokens but must leave native prose on a numeric mismatch."""
    native = "The reading and repeat were 1,250.00 and 1,250.00 at 08:15."
    assert rendition(text, native) == (text if accepted else None)
