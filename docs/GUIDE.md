# Running the Bots 24/7 on a VPS

This guide is for Linux/VPS. The goal is to keep the bots running reliably, so closing SSH doesn't stop them and you can get back to the bot screen at any time.

If you run it on a personal Windows or macOS machine, read the main [README](../README.md) first.

## How It Works

If you SSH into the VPS and start the bot directly, it stops when the SSH window closes. `screen` creates a virtual terminal on the VPS. The bot runs inside it, so you can leave SSH and the bot keeps running.

## First-Time Setup

### 1. Install Python and screen

Ubuntu/Debian:

```bash
sudo apt update
sudo apt install -y python3 python3-venv python3-pip screen
```

Fedora/CentOS/RHEL:

```bash
sudo dnf install -y python3 python3-pip python3-devel screen
```

### 2. Go to the project folder

For example:

```bash
cd ~/Discord_Voice
```

If your folder is somewhere else, replace `~/Discord_Voice` with the real path.

### 3. Create a virtual environment

```bash
python3 -m venv venv
source venv/bin/activate
python3 -m pip install --upgrade pip
pip install -r requirements.txt
```

Once it is active, the terminal prompt usually starts with `(venv)`.

### 4. Check the token file

`tokens.txt` must be in the same folder as `self-bot.py`.

```bash
ls -l tokens.txt self-bot.py
```

If it doesn't exist yet, create it:

```bash
nano tokens.txt
```

Paste the tokens, one per line. Save in nano with `Ctrl + O`, Enter, then exit with `Ctrl + X`.

## Running the Bot with screen

### 1. Create a screen session

```bash
screen -S discord_voice
```

You are now inside a virtual terminal.

### 2. Start the bot

If the venv is not active yet:

```bash
source venv/bin/activate
```

Start the bot:

```bash
python3 self-bot.py
```

### 3. Answer the bot's prompts

The bot asks for:

- Run mode:
  - `1` Normal Mode.
  - `2` Auto-Room.
- Login speed:
  - Enter or `N`: Safe Mode, 8-second delay.
  - `y`: Turbo Mode, 3-second delay.
- Voice channel ID:
  - One channel: `123456789012345678`
  - Several channels: `123456789012345678 987654321098765432`

When the login step finishes you'll see the control menu.

### 4. Leave SSH while keeping the bot running

Press:

```text
Ctrl + A
```

Release, then press:

```text
D
```

`[detached]` means you have left screen and the bot is still running on the VPS.

## Managing a Running Bot

### List screen sessions

```bash
screen -ls
```

Example output:

```text
12345.discord_voice    (Detached)
```

`Detached` means the bot is running in the background.

### Return to the bot screen

```bash
screen -r discord_voice
```

If several sessions share the name, use the ID:

```bash
screen -r 12345
```

### Stop the bot properly

Return to screen:

```bash
screen -r discord_voice
```

Then choose in the bot menu:

```text
6. Exit
```

Or press `Ctrl + C`. Once the bot has stopped, type:

```bash
exit
```

to close the screen session.

## Starting Again After a VPS Reboot

After the VPS restarts, SSH in and run:

```bash
cd ~/Discord_Voice
screen -S discord_voice
source venv/bin/activate
python3 self-bot.py
```

Enter the channel/mode as usual, then detach with `Ctrl + A`, then `D`.

## Quick Commands

```bash
cd ~/Discord_Voice
screen -S discord_voice
source venv/bin/activate
python3 self-bot.py
```

Detach:

```text
Ctrl + A, then D
```

Return:

```bash
screen -r discord_voice
```

## screen Troubleshooting

### `There is no screen to be resumed`

No screen session is running. Create a new one:

```bash
screen -S discord_voice
```

### screen says the session is `Attached`

The session is open in another SSH connection. Force-detach it and attach here:

```bash
screen -d -r discord_voice
```

Or by ID:

```bash
screen -d -r 12345
```

### Too many old screen sessions

List them:

```bash
screen -ls
```

Remove dead sessions:

```bash
screen -wipe
```

To stop every screen session of the current user:

```bash
pkill screen
```

Only use `pkill screen` when you are sure nothing else important is running inside screen.

## Bot Troubleshooting

### `File tokens.txt not found`

You are in the wrong folder or haven't created `tokens.txt`.

Check:

```bash
pwd
ls -l
```

You should see `self-bot.py` and `tokens.txt` in the same folder.

### `No tokens found`

`tokens.txt` is empty or badly formatted. Open it again:

```bash
nano tokens.txt
```

Each token must be on its own line.

### Missing Python packages

Activate the venv and reinstall:

```bash
source venv/bin/activate
pip install -r requirements.txt
```

### venv creation fails on Ubuntu/Debian

```bash
sudo apt install -y python3-venv python3-pip
python3 -m venv venv
```

### Rebuild a clean environment

Delete only the `venv` folder, not your tokens:

```bash
rm -rf venv
python3 -m venv venv
source venv/bin/activate
python3 -m pip install --upgrade pip
pip install -r requirements.txt
```

## Security

- Never send `tokens.txt` to anyone.
- Never share screenshots that show tokens.
- Don't publish `dead_tokens.txt`, `token_details.csv`, `evs.txt` or `user_info.txt`.
- If you think a token leaked, log the Discord account out on all devices or change its password so the old token stops working.

## Running the Dashboard with systemd (VPS)

This runs `dashboard.py` (the web version) as a service that restarts automatically when the VPS reboots or the process dies, instead of using `screen`.

### 1. Put the code on the VPS and create a venv

```bash
sudo mkdir -p /opt/Discord_Voice
# Copy the whole project into /opt/Discord_Voice (scp, rsync or git clone)
cd /opt/Discord_Voice
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

Put `tokens.txt` and `.env` (created from `.env.example`, with `DASHBOARD_PASSWORD` and `JWT_SECRET`) in `/opt/Discord_Voice`.

### 2. Install the systemd unit

```bash
sudo cp deploy/discord-voice.service /etc/systemd/system/discord-voice.service
sudo systemctl edit discord-voice.service   # adjust WorkingDirectory/ExecStart/User if the project isn't in /opt/Discord_Voice
sudo systemctl daemon-reload
sudo systemctl enable --now discord-voice
```

Check the service:

```bash
systemctl status discord-voice
journalctl -u discord-voice -f
```

### 3. Configure it in the web UI

Open the dashboard (the LAN link, or the tunnel link printed in the log by `journalctl -u discord-voice -f`), log in, then open Settings to set the Owner ID, Discord webhook and the notification / token-filter options. New tunnel links are sent to the webhook and as a DM to the owner according to those options.
