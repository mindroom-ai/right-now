"""Verify access controls and all current members from one Matrix state response."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Collection

    from mindroom.plugin_api import RoomStateEvent

ROOM_TYPES = (
    "m.room.create",
    "m.room.member",
    "m.room.join_rules",
    "m.room.history_visibility",
    "m.room.guest_access",
    "m.room.third_party_invite",
)


def private_room(
    state: dict[str, dict[str, RoomStateEvent]] | None,
    owner: str,
    responder: str,
    trusted: Collection[str],
) -> bool:
    """Default absent Matrix policy events, not absent or incomplete room state."""
    if (
        state is None
        or not set(ROOM_TYPES).issubset(state)
        or set(state["m.room.create"]) != {""}
        or state["m.room.third_party_invite"]
        or owner == responder
        or responder not in trusted
    ):
        return False
    if not _private_policy(state):
        return False
    joined = set()
    for user, event in state["m.room.member"].items():
        if not user.startswith("@") or ":" not in user:
            return False
        if (membership := event.content.get("membership")) == "join":
            if user != owner and user not in trusted:
                return False
            joined.add(user)
        elif membership not in ("ban", "leave"):
            return False  # Includes invites/knocks even for a currently eligible agent.
    return owner in joined and responder in joined


def _private_policy(state: dict[str, dict[str, RoomStateEvent]]) -> bool:
    policy: dict[str, object] = {}
    for event_type, field, allowed in (
        ("m.room.join_rules", "join_rule", ("invite",)),
        ("m.room.guest_access", "guest_access", ("forbidden", "can_join")),
        ("m.room.history_visibility", "history_visibility", ("shared", "invited", "joined")),
    ):
        events = state[event_type]
        if events:
            if set(events) != {""} or (value := events[""].content.get(field)) not in allowed:
                return False
            policy[field] = value
    # Guest access never substitutes for explicit invitation and nonpublic history policy.
    return policy.get("guest_access") != "can_join" or {"join_rule", "history_visibility"} <= policy.keys()
