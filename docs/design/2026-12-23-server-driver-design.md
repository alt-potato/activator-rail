# Activator Rail: server driver design

Status: approved

Items marked **(call)** were chosen by the author of this document, not requested, and are open to correction.

## Intent

Activator Rail runs a modded Forge 1.20.1 server and the services around it on an Oracle Cloud Ampere (aarch64) Linux host.
It replaces a pair of shell scripts and an in-game Discord mod, which fail in three ways:

- The Discord mod lives inside the process that is shutting down, so shutdown messages are unreliable.
- Discord mods can silence a whole channel, but not individual messages.
- Starting, restarting and attaching depend on fixed sleeps, screen scraping and a 60-second stop limit. A slow save can leave the server down.

## Goals

- Relay chat both ways between one Discord channel and the game, choosing per message whether it notifies.
- Report every server stop, including crashes.
- Start, stop and restart the server without races.
- Restart at set times, daily or weekly, if nobody is online.
- Attach to the live server console.
- Run a standalone BlueMap instance.
- Control everything through `activator-rail msg <command>`.

## Non-goals

- Installing or configuring nginx, PHP, the database or BlueMap, including its access to modpack textures. Example configs are provided.
- Live player markers on the map.
- Multiple servers or multiple Discord channels.
- Discord slash commands or server administration from Discord.
- Restarting automatically after a crash.
- Backups.

## Anti-goals

- Updating or crashing the driver must never take the Minecraft server down.
- A save must never be interrupted by an automatic kill. The one exception is a host that is shutting down and has waited as long as it can.
- Credentials must never be committed or logged.

## Approaches considered

| Approach | Trade-off |
|---|---|
| A. tmux + server log + RCON | One codebase, but events are inferred from log text, and unusual modded deaths could be missed |
| **B. tmux + Forge bridge mod (chosen)** | Exact events, at the cost of a second codebase and a shared protocol |
| C. Driver owns the console, no tmux | A driver restart kills the server, and attach has to be rebuilt |

B was picked for correctness.

## Architecture

```
Discord <--gateway / webhook--> driver <--bridge.sock--> bridge mod (in Forge)
                                  |
activator-rail msg --control.sock-+--tmux--> Minecraft session
                                  +--tmux--> BlueMap session
```

```
driver/       Rust binary: daemon, msg client and attach
bridge-mod/   Forge 1.20.1 mod, Java 17 bytecode
examples/     config, secrets template, systemd units, nginx site
```

### Driver

One Rust binary with three modes:

- `activator-rail daemon` runs the service.
- `activator-rail msg <command>` sends one command to the daemon.
- `activator-rail attach` opens the server's tmux session.

It runs as a systemd user service with lingering enabled. The unit uses `KillMode=process`, so stopping the driver leaves the tmux sessions alive, and `OOMPolicy=continue`, so the driver outlives a server that runs out of memory and can report it.

### Sessions

Minecraft and BlueMap each run in a named session on a dedicated tmux server (`tmux -L activator-rail`). On startup the driver adopts any session that already exists.

A process can outlive its session, for example when tmux is killed while Java is saving. The driver watches the process itself, so such a server still counts as running, and no second one is started beside it. The process ID and start time are kept in the runtime directory, so a driver that starts later finds the process again. If that record is missing, the driver still refuses to start a server while a bridge mod is connected, which lasts until the save is finished.

### Server lifecycle

States: `stopped`, `starting`, `running`, `stopping`.

- **Start:** create the session. The state becomes `running` when the mod reports the server is ready.
- **Stop:** ask the mod to stop the server. If the mod is not connected, send SIGTERM to the server process. A mod that reconnects without knowing of the stop is asked again, and if it stays disconnected for 30 seconds, the process is sent SIGTERM, at most once per stop. The stop is complete only when that process has exited.
- **Restart:** stop, wait for the exit, then start.
- **Slow stop:** after a configurable time (5 minutes by default), post a notifying warning and keep waiting. Never kill.
- **Unexpected stop:** any exit that was requested neither through the driver nor by an in-game or console `stop` command. It is posted as "Server stopped unexpectedly".

The daemon does not start Minecraft when the daemon itself starts. **(call)** This way, updating the driver cannot revive a server that was stopped on purpose.

### Scheduled restarts

The driver does the same as `server-restart-if-empty` at each time listed in `server.restart_times`, in the host's time zone. A time is daily, or weekly if it has a weekday. **(call)** This replaced a systemd timer, so that the time is set in `config.toml` with everything else.

If players are online, the restart is skipped until the next listed time and a short message in game and on Discord says so. If the mod is not connected, the player count is unknown, so the restart is skipped and the driver logs an error.

### Host shutdown

A separate systemd user unit stops BlueMap, then runs `server-stop-and-wait`, when the host shuts down or reboots. It is ordered to stop before the driver, but does not depend on it, so restarting the driver leaves Minecraft running. It waits up to 10 minutes, for which the user manager's own stop timeout has to be raised.

Power loss and forced stops are not covered, because nothing announces them inside the host.

## Bridge mod

The mod is server-side only, and clients do not need it. It reads the socket path from the `ACTIVATOR_RAIL_BRIDGE` environment variable, which the driver sets at launch. Without that variable it does nothing.

The driver listens and the mod connects, retrying until it succeeds, so either side can restart. Once the server has stopped and saved, the mod sends what is queued and disconnects for good. If the process then does not exit by itself, a stop still ends with the SIGTERM described above. Socket work happens off the server thread. Game actions run on the server thread. Events that occur while disconnected are dropped.

### Protocol

Newline-delimited JSON over a Unix socket.

| Direction | Message | Contents |
|---|---|---|
| mod to driver | `hello` | protocol version, whether the server is ready, whether it is stopping, player count and maximum (once ready) |
| mod to driver | `ready` | none |
| mod to driver | `player_count` | players online and maximum, sent when either changes |
| mod to driver | `chat` | player name, UUID, text |
| mod to driver | `join`, `leave` | player name |
| mod to driver | `death`, `advancement` | rendered text |
| mod to driver | `stop_requested` | none |
| mod to driver | `reply` | request id, lines or error |
| driver to mod | `broadcast` | author (optional), text |
| driver to mod | `players` | request id |
| driver to mod | `command` | request id, command line |
| driver to mod | `stop` | none |

If the protocol versions differ, the driver refuses the connection and reports it in `status`.

Deaths and advancements respect the game rules and advancement settings that control whether they are announced in chat. Cancelled chat messages are not relayed.

## Discord

Player chat is sent through a webhook, as a bot cannot change its name and avatar for each message.
Everything else is sent and received through a bot, which needs the message content intent and permission to post in the channel.

| Event | Notifies |
|---|---|
| Player chat | yes |
| `say` | yes |
| `say-silent` | no |
| Join, leave, death, advancement | no |
| Server starting, ready, stopping, stopped, restarting; scheduled restart skipped | no |
| Unexpected stop, slow stop **(call)** | yes |

These are the defaults. `discord.notify` in `config.toml` lists the events that notify, except for `say` and `say-silent`, which always do as shown.

Silent messages set Discord's `SUPPRESS_NOTIFICATIONS` flag.

- Player chat uses the player's name and a head avatar from a configurable URL template.
- Restarts by `server-restart-if-empty` are announced as scheduled, whoever ran it, and can have their own messages.
- Server events, joins and leaves can each have a list of messages in `config.toml`. One is picked at random, never the same twice in a row if there is another. A blank one sends nothing.
- Game messages cannot ping anyone, so players cannot trigger `@everyone`. **(call)**
- Messages from bots and webhooks are ignored, which prevents echo loops.
- Discord messages appear in game with the author's display name. Line breaks become spaces, and attachments appear as links.
- Outgoing messages keep their order, obey rate limits and are retried on temporary failures. The queue is bounded and drops the oldest message when full.
- The bot's presence shows the server's state and player count. Changes are sent at most every 5 seconds, and again for each new gateway session. Discord ignores `details` from bots, so the count is in `state`. The texts can be set in `config.toml`, one for each state, as random ones would change with every update.
- On shutdown, the driver spends a few seconds sending what is queued.

A Discord outage never blocks server management.

## BlueMap

The driver starts and stops the standalone BlueMap process using a configured command line. BlueMap watches the world and updates the map itself, so there is no render command. **(call)**

nginx serves the web files, and BlueMap's `sql.php` serves tiles from the database. nginx, PHP and the database stay under systemd. `status` requests a configured map URL that is stored in the database, which checks all three at once.

## Commands

The style follows Noctalia: plain-text replies, errors that start with `error:` and exit with code 1, and a generated `msg --help`.

| Command | Effect |
|---|---|
| `status` | server state, players, bridge, Discord, BlueMap and map URL |
| `server-start`, `server-stop`, `server-restart` | control the server |
| `server-stop-and-wait` | stop the server if it is running, and return once it has exited |
| `server-restart-if-empty` | restart only when nobody is online |
| `server-command <command>` | run a console command and print its output |
| `say <text>` | post to both the game and Discord, notifying |
| `say-silent <text>` | the same, without a Discord notification |
| `bluemap-start`, `bluemap-stop` | control BlueMap |

Other lifecycle commands return once the request is accepted. `status` shows progress. A command that conflicts with the current state returns an error.

Both sockets live in `$XDG_RUNTIME_DIR/activator-rail/`, accessible only to the owning user.

## Configuration and secrets

- `~/.config/activator-rail/config.toml` holds launch commands, directories, the channel ID, URLs and the slow-stop limit.
- `~/.config/activator-rail/secrets.toml` holds the bot token and webhook URL. The driver refuses to start if other users can read it.
- The repository contains only a secrets template with placeholders, and `.gitignore` covers the real filename.

## Testing

- **Unit:** lifecycle transitions, notification choices, message formatting, protocol encoding.
- **Integration:** real tmux sessions running a stand-in process, a fake bridge client and a local HTTP server in place of Discord.
- **Manual, on the modpack:** chat both ways, a modded death message, an advancement, a normal stop, a killed process, and a driver restart while the server is running.

## Risk to check early

Modded death and advancement text must render as readable English on a dedicated server, including Fabric mods loaded through Connector.

Forge loads the mods' own English text only on clients. While the driver is in use, the bridge mod therefore reads `assets/*/lang/en_us.json` from every loaded mod and uses it for keys the server's language lacks. Text sent to players stays translatable. What remains to check is one modded death on the real server, from a Forge mod and from a Fabric mod.

## Repository conventions

- Conventional commits, with no co-author lines.
- No agent-related files. Local tooling folders are excluded through `.git/info/exclude`.
- No speculative features, and self-explanatory code in preference to comments.

## Left to the implementer

Crate choices, internal module layout, retry timings, queue size and exact message wording.
