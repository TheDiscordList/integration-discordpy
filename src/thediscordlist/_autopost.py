"""One call wires a discord.py, Pycord, nextcord or disnake client to its listing."""

from __future__ import annotations

import asyncio
import logging
import re
import sys
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, TypedDict

from ._http import DEFAULT_BASE_URL, ApiClient
from ._publishers import (
    HEARTBEAT_DEFAULT_INTERVAL,
    STATS_INTERVAL,
    CommandsPublisher,
    Deps,
    HeartbeatPublisher,
    PostResult,
    StatsPublisher,
)
from ._topology import ServerCountFn, Topology, detect_topology

if TYPE_CHECKING:
    from typing_extensions import Unpack

log = logging.getLogger("thediscordlist")

__all__ = ["Autoposter", "autopost"]

_DISABLED = PostResult(False, None, "disabled")

_GUILD_EVENTS = ("on_guild_join", "on_guild_remove")
#: The `on_connect`, `on_resumed` and `on_disconnect` forms fire for auto-sharded
#: clients too, but `on_ready` only once, so a re-identified shard needs its own.
_SHARD_EVENTS = ("on_connect", "on_ready", "on_shard_ready", "on_resumed", "on_disconnect")


class AutopostOptions(TypedDict, total=False):
    """The keyword options of :func:`autopost`. Defaults live in :class:`Autoposter`."""

    bot_id: int | str | None
    stats: bool
    heartbeat: bool
    commands: bool
    stats_interval: float
    heartbeat_interval: float
    post_empty_commands: bool
    cluster: tuple[int, int] | None
    server_count: ServerCountFn | None


class Autoposter:
    """Owns the three publishers and the HTTP session.

    Created by :func:`autopost`; you rarely construct one yourself. Every method
    returns rather than raises, so nothing here can take a bot down.
    """

    def __init__(self, client: Any, api: ApiClient, **options: Unpack[AutopostOptions]) -> None:
        if unknown := options.keys() - AutopostOptions.__optional_keys__:
            raise TypeError(f"unexpected autopost options: {', '.join(sorted(unknown))}")
        self._client = client
        self._api = api
        bot_id = options.get("bot_id")
        self._bot_id = str(bot_id) if bot_id else None
        self._want = {
            "stats": options.get("stats", True),
            "heartbeat": options.get("heartbeat", True),
            "commands": options.get("commands", True),
        }
        self._stats_interval = options.get("stats_interval", STATS_INTERVAL)
        self._heartbeat_interval = options.get("heartbeat_interval", HEARTBEAT_DEFAULT_INTERVAL)
        self._post_empty_commands = options.get("post_empty_commands", False)
        self._cluster = options.get("cluster")
        self._server_count = options.get("server_count")

        self.topology: Topology | None = None
        self._stats: StatsPublisher | None = None
        self._heartbeat: HeartbeatPublisher | None = None
        self._commands: CommandsPublisher | None = None
        self._started = False
        self._closed = False

    # -- lifecycle ----------------------------------------------------------

    def start(self) -> None:
        """Detects the topology and starts the publishers. Needs a running loop.

        Called for you right after login (discord.py's ``setup_hook``, or the
        end of ``login()`` elsewhere) -- so the application id is known, and
        before the gateway connects, so the first heartbeat reports "connecting"
        rather than letting a booting bot look dead on its own status page.
        """
        if self._started or self._closed:
            return
        self._started = True

        bot_id = self._bot_id or getattr(self._client, "application_id", None)
        if not bot_id:
            log.error(
                "[thediscordlist] could not read client.application_id; pass bot_id= with your "
                "Discord application id. Auto-posting is off."
            )
            return
        self._bot_id = str(bot_id)

        topology = detect_topology(self._client, self._cluster)
        self.topology = topology
        log.info(
            "[thediscordlist] topology=%s cluster=%s/%s shards=%s stats_publisher=%s",
            topology.kind,
            topology.cluster_id,
            topology.cluster_count,
            topology.shard_count,
            topology.is_stats_publisher,
        )

        intents = getattr(self._client, "intents", None)
        if intents is not None and not getattr(intents, "guilds", True):
            log.warning(
                "[thediscordlist] the Guilds intent is off. The guild cache never fills, so the "
                "reported server count will be wrong."
            )

        deps = Deps(self._api, self._client, topology, self._bot_id, self._on_auth_failure)

        if self._want["stats"] and not topology.aggregates and self._server_count is None:
            # This process holds a subset of the shards, so it sees a subset of the
            # guilds. Publishing that as the total would be a wrong number, which
            # is worse than no number.
            if topology.is_stats_publisher:
                log.warning(
                    "[thediscordlist] this process runs %d of %d shards, so it cannot count every "
                    "guild. Stats posting is off; pass server_count=<callable> that returns the "
                    "bot-wide total to turn it back on.",
                    len(topology.shard_ids),
                    topology.shard_count,
                )
            self._want["stats"] = False

        if self._want["stats"]:
            self._stats = StatsPublisher(deps, self._stats_interval, self._server_count)
            self._stats.start()
            _on_events(self._client, _GUILD_EVENTS, self._stats.on_guild_change)
        if self._want["heartbeat"]:
            self._heartbeat = HeartbeatPublisher(deps, self._heartbeat_interval)
            self._heartbeat.start()
            _on_events(self._client, _SHARD_EVENTS, self._heartbeat.beat_now)
        if self._want["commands"]:
            self._commands = CommandsPublisher(deps, self._post_empty_commands)
            self._commands.start()

    async def close(self) -> None:
        """Stops every publisher and closes the HTTP session. Not restartable.

        Called for you when the client closes.
        """
        self._closed = True
        for publisher in (self._stats, self._heartbeat, self._commands):
            if publisher is not None:
                publisher.stop()
        await self._api.close()

    def _on_auth_failure(self) -> None:
        """A 401 is fatal for every publisher, not just the one that saw it."""
        for publisher in (self._stats, self._heartbeat, self._commands):
            if publisher is not None:
                publisher.stop("unauthorized")

    # -- manual posts -------------------------------------------------------

    async def post_stats(self) -> PostResult:
        """Posts the server count now, subject to the one-per-minute floor."""
        return await self._stats.post() if self._stats and not self._closed else _DISABLED

    async def post_heartbeat(self) -> PostResult:
        return await self._heartbeat.post() if self._heartbeat and not self._closed else _DISABLED

    async def post_commands(self) -> PostResult:
        """Re-publishes the command list; call it after re-registering in-process."""
        return await self._commands.post() if self._commands and not self._closed else _DISABLED


def autopost(
    client: Any,
    token: str | None,
    *,
    base_url: str = DEFAULT_BASE_URL,
    **options: Unpack[AutopostOptions],
) -> Autoposter:
    """Wires a Discord client to its TheDiscordList listing.

    .. code-block:: python

        bot = commands.Bot(command_prefix="!", intents=discord.Intents.default())
        autopost(bot, os.environ["TDL_TOKEN"])
        bot.run(os.environ["DISCORD_TOKEN"])

    Safe to call before or after the client starts, and with no running event
    loop. With a falsy ``token`` it warns once and returns an inert instance --
    a forgotten environment variable must never take down a deploy.

    :param client: any ``Client`` from discord.py, Pycord, nextcord or disnake,
        including their ``Bot`` and auto-sharded variants.
    :param token: the listing's stats token, from its manage page -> API tab.
    :param bot_id: the Discord *application* id. Defaults to
        ``client.application_id``, which is what the API keys on -- for legacy
        bots it differs from the bot user id. Pycord, nextcord and disnake only
        learn it from READY, so without it one ``application_info()`` call is
        made right after login.
    :param stats_interval: seconds between guild-count checks, 300 by default.
        A guild join or removal also posts, 20s after the last one. Clamped to
        a 60s minimum, which is also the hard floor between two posts.
    :param heartbeat_interval: the starting cadence, 30 by default and clamped
        to 15-60s. Each response retunes it from the server's grace window.
    :param post_empty_commands: send an empty command list, which *clears* the
        listing. Off by default.
    :param cluster: ``(cluster_id, cluster_count)`` when the bot's shards are
        split across processes. Required for heartbeats in that topology: a
        wrong ``cluster_count`` deletes sibling clusters server-side.
    :param server_count: a callable returning the bot-wide guild total. Needed
        only when one process cannot see every shard.
    """
    from . import __version__  # deferred: the package is mid-import at module load

    # Forgive a token pasted with surrounding whitespace or its "Bearer " prefix.
    token = re.sub(r"^bearer\s+", "", (token or "").strip(), flags=re.IGNORECASE)
    poster = Autoposter(
        client,
        ApiClient(
            token,
            base_url,
            f"thediscordlist-py/{__version__} ({_library(client)})",
        ),
        **options,
    )

    if not token:
        log.warning("[thediscordlist] no stats token supplied; auto-posting is disabled.")
        return poster

    _wire(client, poster)
    return poster


def _wire(client: Any, poster: Autoposter) -> None:
    """Hangs start/stop off the client's own lifecycle.

    The moment that matters is "after login, before connect": the application
    id is known and the gateway is not up yet. discord.py names it
    ``setup_hook``; Pycord, nextcord and disnake have no such hook, so the end
    of ``login()`` stands in. Every hook chains rather than replaces, so a user
    override still runs.
    """
    if getattr(client, "application_id", None) is not None and _loop_running():
        poster.start()  # already logged in -- e.g. called from a cog or on_ready
    elif hasattr(client, "setup_hook"):
        original_setup = client.setup_hook

        async def setup_hook() -> None:
            await original_setup()
            poster.start()

        client.setup_hook = setup_hook
    else:
        original_login = client.login

        async def login(*args: Any, **kwargs: Any) -> None:
            await original_login(*args, **kwargs)
            # The forks only learn the application id from READY, so ask for it
            # here, exactly as discord.py's own login() does.
            if not poster._bot_id and getattr(client, "application_id", None) is None:
                try:
                    poster._bot_id = str((await client.application_info()).id)
                except Exception:
                    log.exception("[thediscordlist] could not fetch the application id")
            poster.start()

        client.login = login

    original_close = client.close

    async def close() -> None:
        await poster.close()
        await original_close()

    client.close = close


def _on_events(client: Any, events: tuple[str, ...], callback: Callable[[], None]) -> None:
    """Runs ``callback`` on each of ``events``, beside the user's own handlers."""

    async def listener(*_: Any) -> None:
        callback()

    for event in events:
        if hasattr(client, "add_listener"):  # commands.Bot
            client.add_listener(listener, event)
            continue

        # A plain Client dispatches only to its own on_<event> attribute, so chain onto it.
        original = getattr(client, event, None)

        async def chained(*args: Any, _original: Any = original) -> None:
            callback()
            if _original is not None:
                await _original(*args)

        setattr(client, event, chained)


def _loop_running() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


#: Pycord also imports as ``discord``; only its ``__title__`` tells the two apart.
_DISTRIBUTIONS = {"discord": "discord.py", "pycord": "py-cord"}


def _library(client: Any) -> str:
    """The client's library for the User-Agent, e.g. ``py-cord 2.8.1``."""
    module = sys.modules.get(type(client).__module__.partition(".")[0])
    title = str(getattr(module, "__title__", "unknown"))
    return f"{_DISTRIBUTIONS.get(title, title)} {getattr(module, '__version__', 'unknown')}"
