# Activator Rail

Runs a Forge 1.20.1 Minecraft server and a standalone BlueMap instance on a Linux host, and relays chat between the game and one Discord channel.

It has two parts:

- `activator-rail`, a driver that runs the server and BlueMap in tmux sessions and talks to Discord.
- A server-side Forge mod that tells the driver what happens in game. Players do not need it.

Restarting or updating the driver leaves the server running.
The driver never kills a server, and does not restart one that crashed.

## Requirements

- Linux 5.3 or newer, with systemd. aarch64 is supported.
- tmux 2.7 or newer.
- System CA certificates.
- To build the driver: Rust 1.89 or newer and a C compiler.
- To build the mod: a JDK from 17 to 20.
- A Forge 1.20.1 server, 47.1.0 or newer.
- For the map: the BlueMap command-line version and the Java version it asks for (25 for BlueMap 5.31), nginx, PHP 7.4 or newer with PHP-FPM, and MariaDB, MySQL or PostgreSQL.
  PHP also needs its PDO driver, `pdo_mysql` or `pdo_pgsql`: package `php-mysql` or `php-pgsql` on Debian and Ubuntu, `php-mysqlnd` or `php-pgsql` on Oracle Linux and similar; on Arch, `pdo_mysql` comes with `php` and `pdo_pgsql` with `php-pgsql`, and both are enabled in `php.ini`.

## Build

Run these from the repository root. The driver:

```sh
(cd driver && cargo build --release)
```

The mod, with the path to your JDK:

```sh
(cd bridge-mod && JAVA_HOME=/path/to/jdk-17 ./gradlew build)
```

The mod does not have to be built on the server.

## Install

```sh
install -Dm755 driver/target/release/activator-rail ~/.local/bin/activator-rail
cp bridge-mod/build/libs/activator-rail-bridge-*.jar /path/to/server/mods/

mkdir -p ~/.config/activator-rail ~/.config/systemd/user
cp examples/config.toml ~/.config/activator-rail/config.toml
cp examples/secrets.example.toml ~/.config/activator-rail/secrets.toml
chmod 600 ~/.config/activator-rail/secrets.toml
cp examples/systemd/* ~/.config/systemd/user/
```

The mod goes only in the server's `mods` folder, not in the modpack that players install.
It does nothing when the server is started without the driver.

Edit both files in `~/.config/activator-rail/` (see below), then start the driver:

```sh
loginctl enable-linger "$USER"
systemctl --user daemon-reload
systemctl --user enable --now activator-rail.service activator-rail-host-shutdown.service
```

Then give your services time to save the world when the host shuts down; the system's default is two minutes:

```sh
sudo mkdir -p "/etc/systemd/system/user@$(id -u).service.d"
printf '[Service]\nTimeoutStopSec=11min\n' | sudo tee "/etc/systemd/system/user@$(id -u).service.d/activator-rail.conf"
sudo systemctl daemon-reload
```

Lingering keeps your user services running while you are logged out, and starts them at boot.
The commands below assume `~/.local/bin` is on your `PATH`.

## Configure

`config.toml` is read when the driver starts, so restart the driver after changing it.
Use absolute paths; `~` and variables are not expanded.

| Setting | Meaning |
|---|---|
| `server.directory` | the server's folder |
| `server.command` | the command that starts the server, one argument per item |
| `server.slow_stop_minutes` | how long a stop may take before Discord is warned (default 5) |
| `server.restart_times` | when to restart the server; see [Scheduled restarts](#scheduled-restarts) |
| `bluemap.directory` | the folder BlueMap runs in |
| `bluemap.command` | the command that starts BlueMap |
| `bluemap.health_url` | a map URL that `status` requests |
| `discord.channel_id` | the channel to relay |
| `discord.avatar_url` | avatar for player messages; `{uuid}` is replaced with the player's UUID |
| `discord.presence` | whether the bot shows the server's state and player count (default true) |
| `discord.status` | the texts of that status; see [Status](#status) |
| `discord.notify` | which events notify people; see [Notifications](#notifications) |
| `discord.messages` | what the bot says about server events; see [Messages](#messages) |

### The server command

`server.command` must be Java itself, or a script that ends by `exec`ing Java.
Forge's `run.sh` does not use `exec`, so do not use it: the driver could not signal the server, and could not tell when it has exited.
Write out what `run.sh` does instead. For Forge 47.4.32:

```toml
command = [
    "/usr/lib/jvm/graalvm-25/bin/java",
    "@user_jvm_args.txt",
    "@libraries/net/minecraftforge/forge/1.20.1-47.4.32/unix_args.txt",
    "nogui",
]
```

Memory and other JVM options go in `user_jvm_args.txt`.
The same rule applies to `bluemap.command`.

## Discord

1. In the channel's settings, under Integrations, create a webhook. Copy its URL into `webhook_url` in `secrets.toml`.
2. In the [Discord developer portal](https://discord.com/developers/applications), create an application. On its Bot page, copy the token into `bot_token`.
3. On the same page, enable the **Message Content Intent**.
4. Under OAuth2, generate an invite URL with the `bot` scope and the View Channels and Send Messages permissions, and use it to add the bot to your server. The bot must be able to see the channel and post in it.
5. Enable Developer Mode (User Settings, Advanced), right-click the channel, copy its ID into `discord.channel_id`.

The webhook posts player chat, with each player's name and avatar. The bot posts everything else and reads the channel, so both must use the same channel.
Messages from bots and webhooks are not shown in game.

### Status

While the server runs, the bot's status is "Playing Minecraft" with the number of players, such as "3/10 players".
Otherwise it says that the server is starting, stopping, restarting or down.
The bot is offline while the driver is not running.

To change the texts, set any of these in `config.toml`. These are the defaults:

```toml
[discord.status]
playing = "Minecraft"
players = "{online}/{max} players"
starting = "Server starting…"
stopping = "Server stopping…"
restarting = "Server restarting…"
stopped = "Server down"
```

Discord puts "Playing" before `playing`.
With `players = ""`, the number of players is not shown.

### Notifications

Player chat, unexpected stops and slow stops notify people; other events are posted as silent messages.
To choose the events that notify, list them all under `[discord]`, above `[discord.status]` and `[discord.messages]`:

```toml
notify = ["chat", "stopped_unexpectedly", "slow_stop", "online"]
```

The events are `chat`, `death`, `advancement` and those listed under [Messages](#messages).
With `notify = []`, no event notifies.
`say` always notifies and `say-silent` never does.

With the Hardcore Revival mod, a death is posted only once the player is really dead, not when knocked out.
The message is then the one for what knocked the player out, instead of "was not rescued in time".

### Messages

To change what the bot says about an event, list one or more messages for it in `config.toml`:

```toml
[discord.messages]
starting = ["Server is starting", "Rolling out the rails..."]
joined = ["{player} joined the game", "{player} hopped on"]
```

| Event | When |
|---|---|
| `starting`, `online` | the server is starting, or players can join |
| `stopping`, `stopped` | the server is stopping, or has stopped |
| `restarting` | `server-restart` restarts the server |
| `restarting_scheduled` | a scheduled restart or `server-restart-if-empty` restarts the server |
| `restart_skipped` | the same, but nothing is done because players are online |
| `stopped_unexpectedly` | the server ended without being asked to |
| `slow_stop` | a stop is taking longer than `server.slow_stop_minutes` |
| `joined`, `left` | a player joins or leaves |

Events left out keep their usual message. `restarting_scheduled` uses the `restarting` messages if left out.

The driver picks a message at random, but not the same one twice in a row if there is another. List a message more than once to make it more likely.
If it picks a blank message (`""`), it sends nothing, so `stopped = [""]` turns that event's message off. For `stopped_unexpectedly` and `slow_stop`, that includes the notification.
In `joined` and `left`, `{player}` is replaced with the player's name.
Discord's markdown works; pings do not.

## BlueMap

nginx, PHP and the database run as ordinary system services; the driver only runs BlueMap.
BlueMap's wiki covers [installation](https://bluemap.bluecolored.de/wiki/getting-started/Installation.html), [SQL storage](https://bluemap.bluecolored.de/wiki/customization/Storages.html) and [serving it with nginx](https://bluemap.bluecolored.de/wiki/webserver/ExternalWebserversSQL.html).

1. Create a database and a database user for BlueMap.
2. Put the BlueMap command-line jar in `bluemap.directory`, named as in `bluemap.command`, and run it there once with no options. It writes its configuration to `config/`.
3. In `config/core.conf`, read and accept the download (`accept-download`).
4. In `config/webapp.conf`, set `webroot` to a folder that nginx can read, such as `/srv/bluemap/web`, and that your user can write to: `sudo install -d -o "$USER" /srv/bluemap/web`.
5. BlueMap does not include a database driver. Download one (for MariaDB, Connector/J) into `bluemap.directory`. In `config/storages/sql.conf`, set `driver-jar`, `driver-class`, `connection-url` and the user and password.
6. In each file in `config/maps/`, set `world` to the server's world folder and `storage` to `"sql"`.
7. Run `activator-rail msg bluemap-start`. It creates the web app and starts rendering.
8. In the webroot, set the database settings at the top of `sql.php`. It assumes MySQL or MariaDB; for PostgreSQL, set `$driver = 'pgsql'` and `$port = 5432`.
9. Copy `examples/nginx/bluemap.conf` to `/etc/nginx/conf.d/` and adjust it; the PHP-FPM socket path differs between distributions, and some nginx packages (such as Arch's) need `include /etc/nginx/conf.d/*.conf;` added inside the `http` block of `nginx.conf`. Check it with `nginx -t` and reload nginx. Open the port in the host's firewall and in the cloud provider's rules.

`sql.conf` and `sql.php` contain the database password.
Limit them with `chmod 600 config/storages/sql.conf`, and for `sql.php`, using PHP-FPM's group (often `www-data` or `apache`):

```sh
sudo chgrp apache /srv/bluemap/web/sql.php
chmod 640 /srv/bluemap/web/sql.php
```

With SELinux (Oracle Linux and similar), also label the webroot and let PHP-FPM reach the database:

```sh
sudo semanage fcontext -a -t httpd_sys_content_t '/srv/bluemap/web(/.*)?' && sudo restorecon -Rv /srv/bluemap/web
sudo setsebool -P httpd_can_network_connect_db on
```

Modded blocks need the two options in the example command: `-n` with the folder that holds the mod jars, and `-v` with the Minecraft version.
If blocks were already rendered without their textures, run `bluemap-stop`, then run `bluemap.command` once by hand in `bluemap.directory` with `-f` added and `-u` removed to render everything again, and `bluemap-start`.

For `health_url`, use a map file that comes from the database, such as `http://localhost/maps/overworld/settings.json`.
It loads only when nginx, PHP and the database all work.

## Commands

```
$ activator-rail msg --help
Send a command to the daemon and print its reply

Usage: activator-rail msg <command>

Commands:
  status                    Show the state of the server and everything around it
  server-start              Start the server
  server-stop               Stop the server
  server-stop-and-wait      Stop the server if it is running, and wait until it has exited
  server-restart            Restart the server
  server-restart-if-empty   Restart the server unless players are online
  server-command <command>  Run a console command and print its output
  say <text>                Post to the game and Discord
  say-silent <text>         The same, without a Discord notification
  bluemap-start             Start BlueMap
  bluemap-stop              Stop BlueMap
```

`server-start`, `server-stop` and `server-restart` return once the request is accepted; `status` shows progress.
The server counts as `running` once the mod reports that it is ready.

The driver does not start Minecraft or BlueMap by itself, including after a reboot.
Use `server-start` and `bluemap-start`.

`bridge: connected` means a server is still up or saving, even beside `server: stopped`; stop it with `server-command stop`.

## Console

```sh
activator-rail attach
```

| Keys | Effect |
|---|---|
| `Ctrl-b d` | detach, leaving the server running |
| `Ctrl-b [` or `Ctrl-b PageUp` | scroll back; `q` returns |

All other tmux shortcuts are disabled on purpose, as is the mouse.
Other keys go to the server, so `Ctrl-c` shuts it down.

BlueMap's console is at `tmux -L activator-rail attach -t bluemap`.

## Scheduled restarts

The driver restarts the server at each of `server.restart_times`, in the host's time zone:

```toml
restart_times = ["05:00"]
```

This is every day at 05:00. For once a week, put a weekday in front: `"Mon 05:00"`.
The weekdays are `Mon`, `Tue`, `Wed`, `Thu`, `Fri`, `Sat` and `Sun`.
List several times to restart at each of them. Without the setting, or with `[]`, the server is never restarted by itself.

If players are online, that restart is skipped until the next listed time, and a message in game and on Discord says so.
A restart missed while the driver was not running is not made up.
If the server is stopped or the mod is not connected, nothing is restarted and the driver's log says why.

Earlier versions used a systemd timer instead. When updating from one, set `restart_times` and remove the timer:

```sh
systemctl --user disable --now activator-rail-restart.timer
rm ~/.config/systemd/user/activator-rail-restart.{service,timer}
systemctl --user daemon-reload
```

## Shutting down the host

`activator-rail-host-shutdown.service` stops BlueMap and Minecraft when the host shuts down or reboots normally, and waits up to 10 minutes for the server to exit.
After that, the system ends whatever is left, even in the middle of a save.
If your server needs longer, raise `TimeoutStopSec` in that unit, and in the `user@` setting from the installation to a little more.

It needs the driver to be running.
It cannot help if the host loses power or is stopped by force, so keep backups.
Oracle Cloud waits up to 15 minutes after a graceful stop or reboot from its console before it cuts the power.

Stopping this unit by hand also stops Minecraft and BlueMap.

## Updating the driver

```sh
install -Dm755 driver/target/release/activator-rail ~/.local/bin/activator-rail
systemctl --user restart activator-rail
```

The server and BlueMap keep running.
A new mod jar takes effect when the server restarts.

## Troubleshooting

The driver's log: `journalctl --user -u activator-rail`.

**`error: the daemon is not running`.**
Check `systemctl --user status activator-rail` and the log.
A mistake in `config.toml`, or a `secrets.toml` that other users can read, stops the driver from starting.

**The server stops right after `server-start`.**
The console closes when Java exits, so run the command from `server.command` by hand in the server's folder, or read `logs/latest.log`.

**BlueMap stops right after `bluemap-start`.**
Its console closes with it, so run `bluemap.command` by hand in `bluemap.directory` to see the error.

**The server stays `starting`.**
Attach and see whether it is still loading. If it has finished, check that the mod is in `mods` and that `status` shows `bridge: connected`.

**`bridge: refused, the mod speaks protocol ...`.**
The driver and the mod are from different versions. Build and install both.

**`server: running` beside `bridge: not connected`.**
The server may have crashed without its process exiting. Attach to check; `server-stop` ends the process.

**A stop takes too long.**
The driver warns in Discord and keeps waiting. Attach and look at the console.
If the mod ignored the stop and the server is still running, press `Ctrl-c` there: the server saves and exits, as with `stop`.
If the server is truly hung, ending the process is up to you.

**`server: running, but its console is gone`.**
The tmux session ended but Java is still running. `server-stop` still works, and the next start has a console again.

**`discord: not connected`, or Discord messages do not appear in game.**
Check the token, the channel ID and the Message Content Intent.
If the log says Discord refused the connection, fix the cause and restart the driver.
