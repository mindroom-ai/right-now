"""Only an explicit, live-authorized catalog can name a status recipient or model destination."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from fnmatch import fnmatchcase
from typing import TYPE_CHECKING, Annotated, Protocol
from urllib.parse import urlsplit

from mindroom.plugin_api import canonical_human_requester_id, entity_directory, isolated_route
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError

from .models import Available

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping

    from mindroom.plugin_api import Config, IsolatedModelRoute, RuntimePaths

_OFFICIAL = "https://api.openai.com/v1/"


class _Eligible(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    agent: str
    user_id: str
    models: Annotated[list[str], Field(min_length=1, max_length=256)]


_ELIGIBLE = TypeAdapter(Annotated[list[_Eligible], Field(max_length=256)])


def opaque_id(kind: str, *parts: object) -> str:
    """A stable, unambiguous identifier over non-secret fields, not a capability."""
    key = json.dumps(parts, ensure_ascii=True, separators=(",", ":")).encode()
    return f"{kind}_{hashlib.sha256(key).hexdigest()}"


@dataclass(frozen=True, slots=True)
class Destination:
    """A current catalog option with server-side route and responder facts for the turn gate."""

    option: Available
    agent: str
    user_id: str
    route: IsolatedModelRoute

    def matches(self, agent: str, user_id: str, route: IsolatedModelRoute) -> bool:
        """Compare the exact Core route and verified responder."""
        return (self.agent, self.user_id, self.route) == (agent, user_id, route)


def exact_owner(user_id: str, config: Config, paths: RuntimePaths) -> bool:
    """Bridges, nonlocal accounts and managed actors never share the canonical owner's record."""
    return (
        user_id.partition(":")[2] == config.get_domain(paths)
        and canonical_human_requester_id(user_id, config, paths) == user_id
    )


def _user_granted(config: Config, agent: str, owner: str) -> bool:
    configured = config.agents[agent]
    generated = config.generated_agent(agent)
    owners = config.generated_agent_owners(agent)
    if generated is not None or owners is not None:
        if owners is None or owner not in owners:
            return False
    elif configured.private is not None:
        # A requester-scoped template is not a proved materialized instance in this directory.
        return False
    elif owner in config.administrators:
        return True
    # Room-only grants cannot prove that a roomless account menu may reveal an agent's name.
    return configured.access is not None and any(fnmatchcase(owner, rule) for rule in configured.access.users)


def _endpoint_host(route: IsolatedModelRoute, extra: dict[str, object], paths: RuntimePaths) -> str | None:
    """The plugin's narrower consent policy, applied to Core's effective operation, not its own resolver."""
    client = extra.get("client_params")
    configured = (client.get("base_url") if isinstance(client, dict) else None) or extra.get("base_url")
    if not isinstance(configured, str) and (
        paths.env_value("OPENAI_BASE_URL") or paths.env_value("OPENAI_BASE_URL_FILE")
    ):
        return None
    if route.provider != "openai":
        return None
    if route.endpoint in {_OFFICIAL + "responses", _OFFICIAL + "chat/completions"}:
        return "api.openai.com"
    url = urlsplit(route.endpoint)
    if (
        isinstance(configured, str)
        and url.hostname in {"127.0.0.1", "::1"}
        and url.port is not None
        and url.port > 0
        and route.endpoint.startswith(configured.rstrip("/") + "/")
    ):
        return url.netloc
    return None


def _chat_allowed(config: Config, agent: str, tags: Collection[str]) -> bool:
    policy = config.ai_policy
    instance = policy.purposes.get("chat", policy.default) if policy is not None else "any"
    principal = config.agents[agent].allow_ai_tags
    ceilings = [rule for rule in (instance, principal) if rule is not None and rule != "any"]
    return not ceilings or bool(set(tags).intersection(*ceilings))


class CatalogContext(Protocol):
    """Public facts shared by a PluginContext and the config-reloaded service observer."""

    @property
    def config(self) -> Config:
        """The config being served."""
        ...

    @property
    def runtime_paths(self) -> RuntimePaths:
        """The primary's path and Matrix identity context."""
        ...

    @property
    def settings(self) -> Mapping[str, object]:
        """Current administrator settings for the plugin."""
        ...


def catalog(context: CatalogContext, owner: str) -> dict[str, Destination]:
    """Resolve only explicit entries against the live config, exact account and narrow verifiable route family."""
    config, paths = context.config, context.runtime_paths
    if not exact_owner(owner, config, paths):
        return {}
    try:
        eligible = _ELIGIBLE.validate_python(context.settings.get("eligible", []))
    except ValidationError:
        return {}
    entities = entity_directory(config, paths)
    choices: dict[str, Destination] = {}
    for item in eligible:
        entity = entities.get(item.user_id)
        if (
            entity is None
            or entity.kind != "agent"
            or entity.name != item.agent
            or not _user_granted(config, item.agent, owner)
        ):
            continue
        recipient = opaque_id("r", item.agent, item.user_id)
        for alias in item.models:
            if alias not in dict.keys(config.models):  # Never mint a consent choice for a virtual alias.
                continue
            model = config.models[alias]
            if (
                model.provider != "openai"
                or model.host is not None
                or not _chat_allowed(config, item.agent, model.tags)
                or (route := isolated_route(config, paths, alias)) is None
                or (host := _endpoint_host(route, model.extra_kwargs or {}, paths)) is None
            ):
                continue
            id_ = opaque_id("d", recipient, alias, route.provider, route.model_id, route.api, route.endpoint)
            option = Available(
                id=id_,
                recipient_id=recipient,
                agent_name=entity.display_name,
                model=alias,
                model_id=route.model_id,
                provider=route.provider,
                endpoint_host=host,
            )
            choices[id_] = Destination(option, item.agent, item.user_id, route)
    return choices


def trusted_users(available: Mapping[str, Destination], audience: Collection[str]) -> set[str]:
    """Map only still-eligible selected destinations to trusted Matrix identities."""
    return {available[key].user_id for key in audience if key in available}
