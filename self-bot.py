
import discord
import asyncio
import logging
import os
import sys
import csv
from typing import List, Optional
from colorama import Fore, Style, init

# Initialize Colorama
init(autoreset=True)

# -----------------------------------------------------------------------------
# MONKEY PATCH: Fix discord.py-self compatibility with new Discord API
# -----------------------------------------------------------------------------
try:
    import discord
    
    # 1. Helper to safely patch FriendFlags
    def _patched_friend_flags_from_dict(cls, data):
        if data is None:
            return cls.all() # Return all flags true if data is missing
        try:
            return cls(all=data.get('all', True), 
                     mutual_guilds=data.get('mutual_guilds', True), 
                     mutual_friends=data.get('mutual_friends', True))
        except Exception:
            return cls.all()

    # 2. Locate and patch FriendFlags (It can be in enums or flags depending on version)
    TargetFlags = getattr(discord.enums, 'FriendFlags', None)
    if not TargetFlags:
         TargetFlags = getattr(discord.flags, 'FriendFlags', None)

    if TargetFlags:
        TargetFlags._from_dict = classmethod(_patched_friend_flags_from_dict)
        print(Fore.GREEN + "[+] Applied hotfix for start-up crash (FriendFlags).")
    else:
        print(Fore.YELLOW + "[!] Warning: Could not find FriendFlags to patch. Bot might crash on startup.")
        
except Exception as e:
    print(Fore.YELLOW + f"[!] Could not apply hotfix: {e}")

# -----------------------------------------------------------------------------
# LOGGING SETUP
# -----------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%H:%M:%S'
)
# Silence noisy logs from external libraries, show only critical errors
logging.getLogger('discord').setLevel(logging.ERROR)
logging.getLogger('discord.client').setLevel(logging.ERROR)
logging.getLogger('discord.gateway').setLevel(logging.WARNING)
logging.getLogger('discord.http').setLevel(logging.ERROR)
logging.getLogger('websockets').setLevel(logging.ERROR)
logging.getLogger('aiohttp').setLevel(logging.ERROR)

logger = logging.getLogger("MGL_Bot")

# -----------------------------------------------------------------------------
# CONSTANTS
# -----------------------------------------------------------------------------
BANNER = """
 ███╗   ███╗ ██████╗ ██╗
 ████╗ ████║██╔════╝ ██║
 ██╔████╔██║██║  ███╗██║
 ██║╚██╔╝██║██║   ██║██║
 ██║ ╚═╝ ██║╚██████╔╝███████╗
 ╚═╝     ╚═╝ ╚═════╝ ╚══════╝ 
"""

# -----------------------------------------------------------------------------
# CLASS DEFINITIONS
# -----------------------------------------------------------------------------

class VoiceClone(discord.Client):
    """
    A dedicated client per token, managing the Voice connection.
    """
    def __init__(self, token: str, channel_id: int):
        super().__init__()
        self.token_str: str = token
        self.target_channel_id: int = channel_id
        self.vc: Optional[discord.VoiceClient] = None
        self.is_connected: bool = False
        # Auto-Room tracking: the new channel when moved by the server bot
        self.moved_to_channel: Optional[int] = None
        self.is_leader: bool = False  # mark the leader token

    async def on_ready(self) -> None:
        """Event fired when the bot logs in successfully."""
        logger.info(Fore.GREEN + f"[+] Logged in: {self.user} ({self.token_str[:6]}...)")
        await self.join_vc()

    async def on_voice_state_update(self, member, before, after) -> None:
        """Track when the bot is moved to another channel by the server bot (Auto-Room)."""
        # Only care if this is a leader and was moved
        if not self.is_leader:
            return
        if not self.user or member.id != self.user.id:
            return

        # Detect: was in the lobby, now moved to another channel
        if (before.channel and after.channel
                and before.channel.id != after.channel.id
                and before.channel.id == self.target_channel_id):
            new_ch = after.channel
            self.moved_to_channel = new_ch.id
            logger.info(
                Fore.GREEN + f"[*] LEADER {self.user} moved to room: "
                f"{new_ch.name} ({new_ch.id})"
            )

    async def join_vc(self) -> None:
        """Join the Voice Channel via change_voice_state (bypass the Voice WS handshake)."""
        max_retries = 3
        for attempt in range(max_retries):
            try:
                channel = self.get_channel(self.target_channel_id)
                if not channel:
                    # Try fetching the channel if it isn't cached (sometimes needed)
                    try:
                        channel = await self.fetch_channel(self.target_channel_id)
                    except:
                        pass
                
                if not channel:
                    logger.error(Fore.RED + f"[-] Channel ID {self.target_channel_id} not found for {self.user}")
                    return

                if isinstance(channel, discord.VoiceChannel) or isinstance(channel, discord.StageChannel):
                    guild = channel.guild
                    # Join the channel via change_voice_state (lighter, fewer 4006 errors with a selfbot)
                    # Note: self_video=False by default, the user can enable it later
                    await guild.change_voice_state(channel=channel, self_mute=False, self_deaf=False)
                    
                    # Polling wait for state update (Max 10s)
                    for _ in range(20):
                        await asyncio.sleep(0.5)
                        if guild.me.voice and guild.me.voice.channel and guild.me.voice.channel.id == channel.id:
                            self.is_connected = True
                            logger.info(Fore.CYAN + f"[v] Joined {channel.name} | {self.user}")
                            return # Success
                    
                    logger.warning(Fore.YELLOW + f"[!] Join signal sent but state not updated yet... ({self.user})")
                    # Even if timed out, we don't break immediately, maybe retry or just accept it might update later
                else:
                    logger.warning(Fore.YELLOW + f"[!] ID {self.target_channel_id} is not a Voice Channel.")
                    break
                    
            except Exception as e:
                logger.error(Fore.RED + f"[!] Error joining VC ({self.user}) - Attempt {attempt+1}/{max_retries}: {e}")
                await asyncio.sleep(2)

    async def toggle_state(self, mute: Optional[bool] = None, deaf: Optional[bool] = None, video: Optional[bool] = None) -> None:
        """Toggle Mic/Deaf/Video state."""
        try:
            # 1. Find the Channel (Cache -> Fetch)
            channel = self.get_channel(self.target_channel_id)
            if not channel:
                try:
                    channel = await self.fetch_channel(self.target_channel_id)
                except:
                    pass
            
            if not channel:
                logger.warning(f"[!] Channel {self.target_channel_id} not found for {self.user} (Cannot Toggle)")
                return

            guild = channel.guild
            me = guild.me
            
            # 2. Check Voice State
            if not me.voice or not me.voice.channel:
                logger.warning(f"[!] {self.user} is Ready but NOT in Voice (VoiceState is None).")
                return 

            # 3. Apply Changes
            current_voice_state = me.voice
            new_mute = mute if mute is not None else current_voice_state.self_mute
            new_deaf = deaf if deaf is not None else current_voice_state.self_deaf
            new_video = video if video is not None else current_voice_state.self_video

            await guild.change_voice_state(
                channel=me.voice.channel,
                self_mute=new_mute,
                self_deaf=new_deaf,
                self_video=new_video
            )
            logger.info(f"[i] Update {self.user}: Mute={new_mute}, Deaf={new_deaf}, Cam={new_video}")
            
        except Exception as e:
            logger.error(f"[!] Failed to toggle state for {self.user}: {e}")

class BotManager:
    """Class that centrally manages the bots."""
    def __init__(self):
        self.bots: List[VoiceClone] = []
        self.tokens: List[str] = []
        self.channel_ids: List[int] = []  # supports multiple channels
        self.loop = asyncio.get_event_loop()

    def load_tokens(self, filepath: str = "tokens.txt") -> None:
        """Load tokens from file."""
        if not os.path.exists(filepath):
            logger.error(Fore.RED + "File tokens.txt not found!")
            sys.exit(1)
            
        with open(filepath, "r") as f:
            lines = f.read().splitlines()
            self.tokens = [line.strip() for line in lines if line.strip()]
        
        logger.info(Fore.YELLOW + f"Loaded {len(self.tokens)} tokens.")

    async def safe_start_bot(self, bot: VoiceClone, token: str) -> None:
        """Wrapper to run a bot safely, catching Login errors."""
        try:
            await bot.start(token)
        except discord.LoginFailure:
            logger.error(Fore.RED + f"[-] Authentication Failed: Token {token[:6]}... is invalid or expired.")
        except Exception as e:
            logger.error(Fore.RED + f"[-] Runtime Error ({token[:6]}...): {e}")
            import traceback
            print(Fore.RED + traceback.format_exc())

    async def start_all(self, delay: float = 5.0) -> None:
        """Start all bots (with a delay to avoid rate limits)."""
        tasks = []
        num_channels = len(self.channel_ids)
        
        for i, token in enumerate(self.tokens):
            if len(token) < 5: continue 
            
            # Round-robin: split bots evenly across the channels
            assigned_channel = self.channel_ids[i % num_channels]
            bot = VoiceClone(token, assigned_channel)
            self.bots.append(bot)
            
            logger.info(Fore.BLUE + f"[*] Bot {i+1} → Channel {assigned_channel}")
            
            # Create a background task safely
            asyncio.create_task(self.safe_start_bot(bot, token))
            
            # Small delay between logins
            if i < len(self.tokens) - 1 and delay > 0:
                print(Fore.BLACK + Style.BRIGHT + f"[*] Waiting {delay}s before next login... ({i+1}/{len(self.tokens)})")
                await asyncio.sleep(delay) 

    async def toggle_all(self, mute_toggle: bool = False, cam_toggle: bool = False, deaf_toggle: bool = False) -> None:
        """Helper to toggle state for all bots."""
        ready_bots = [b for b in self.bots if b.is_ready()]
        print(Fore.CYAN + f"[*] Found {len(ready_bots)} ready bots. Executing toggle...")
        
        tasks = []
        for bot in ready_bots:
            tasks.append(bot.toggle_state(mute=mute_toggle, deaf=deaf_toggle, video=cam_toggle))
        
        if tasks:
            await asyncio.gather(*tasks)
            print(Fore.GREEN + "[v] Done executing command.")
        else:
            print(Fore.YELLOW + "[!] No ready bots found.")

    async def spam_reaction(self, channel_id: int, message_id: int, emoji: str) -> None:
        """Have all bots add a reaction to the given message."""
        ready_bots = [b for b in self.bots if b.is_ready()]
        print(Fore.CYAN + f"[*] Found {len(ready_bots)} ready bots. Reacting with {emoji}...")
        
        count = 0
        for bot in ready_bots:
            try:
                # Use a direct HTTP request for speed, avoiding a message fetch
                await bot.http.add_reaction(channel_id, message_id, emoji)
                count += 1
                # Small delay to avoid hammering the API too hard
                await asyncio.sleep(0.1) 
            except Exception as e:
                logger.error(f"[!] Bot {bot.user} failed to react: {e}")
        
        print(Fore.GREEN + f"[v] Reacted {count}/{len(ready_bots)} times.")

    async def rename_all(self, new_name: str) -> None:
        """Rename all bots."""
        ready_bots = [b for b in self.bots if b.is_ready()]
        target_nick = None if new_name.lower() == 'reset' else new_name
        
        print(Fore.CYAN + f"[*] Renaming {len(ready_bots)} bots to '{target_nick if target_nick else '(Default Name)'}'...")
        
        count = 0
        for bot in ready_bots:
            try:
                # Find the Guild from that bot's Channel ID
                channel = bot.get_channel(bot.target_channel_id)
                if not channel:
                    try:
                        channel = await bot.fetch_channel(bot.target_channel_id)
                    except:
                        pass
                
                if channel:
                    # Rename
                    await channel.guild.me.edit(nick=target_nick)
                    logger.info(f"[+] Renamed {bot.user}")
                    count += 1
                else:
                    logger.warning(f"[!] Guild not found for {bot.user}")
                
                # Safe delay
                await asyncio.sleep(1.0)
            except Exception as e:
                logger.error(f"[!] Rename failed for {bot.user}: {e}")
        
        print(Fore.GREEN + f"[v] Success: {count}/{len(ready_bots)}")

    async def auto_room_mode(self, lobby_id: int, leader_count: int = 5, delay: float = 5.0) -> None:
        """Auto-Room mode: leaders join the lobby, wait to be moved, then distribute the rest."""
        total = len(self.tokens)
        if total < leader_count:
            print(Fore.RED + f"[!] At least {leader_count} tokens required! Have: {total}")
            return

        # --- Step 1: Send leaders into the lobby ---
        print(Fore.YELLOW + f"\n[*] STEP 1: Sending {leader_count} leaders into lobby {lobby_id}...")
        leaders: List[VoiceClone] = []
        for i in range(leader_count):
            token = self.tokens[i]
            if len(token) < 5:
                continue
            bot = VoiceClone(token, lobby_id)
            bot.is_leader = True  # mark as leader to track the move
            leaders.append(bot)
            self.bots.append(bot)
            logger.info(Fore.BLUE + f"[*] Leader {i+1}/{leader_count} → Lobby {lobby_id}")
            asyncio.create_task(self.safe_start_bot(bot, token))
            if i < leader_count - 1 and delay > 0:
                print(Fore.BLACK + Style.BRIGHT + f"[*] Waiting {delay}s... ({i+1}/{leader_count})")
                await asyncio.sleep(delay)

        # --- Step 2: Wait for the server bot to move the leaders to a new room ---
        print(Fore.YELLOW + f"\n[*] STEP 2: Waiting for the server bot to create a room and move leaders...")
        print(Fore.BLACK + Style.BRIGHT + "    (Timeout: 3 minutes)")

        timeout_seconds: int = 180  # 3 minutes
        new_channel_id: Optional[int] = None

        for tick in range(timeout_seconds * 2):  # check every 0.5s
            await asyncio.sleep(0.5)
            for leader in leaders:
                if leader.moved_to_channel:
                    new_channel_id = leader.moved_to_channel
                    break
            if new_channel_id:
                break
            # Progress every 10s
            if tick > 0 and tick % 20 == 0:
                elapsed = tick // 2
                print(Fore.BLACK + Style.BRIGHT + f"    ... waited {elapsed}s")

        if not new_channel_id:
            print(Fore.RED + "[!] TIMEOUT! No new room detected after 3 minutes.")
            print(Fore.RED + "    Make sure the server bot has an auto-room on lobby join.")
            return

        print(Fore.GREEN + f"[+] New room detected: {new_channel_id}")

        # Wait another 5s to ensure all leaders have been moved
        print(Fore.BLACK + Style.BRIGHT + "    Waiting another 5s to settle...")
        await asyncio.sleep(5)

        # Collect all new rooms (in case leaders were split across several)
        new_rooms: List[int] = list(set(
            leader.moved_to_channel for leader in leaders
            if leader.moved_to_channel
        ))
        print(Fore.GREEN + f"[+] Total new rooms detected: {len(new_rooms)} -> {new_rooms}")

        # --- Step 3: Distribute the remaining tokens into the new rooms ---
        remaining_tokens = self.tokens[leader_count:]
        if not remaining_tokens:
            print(Fore.YELLOW + "[!] No tokens left to distribute.")
            return

        num_rooms = len(new_rooms)
        print(Fore.YELLOW + f"\n[*] STEP 3: Distributing {len(remaining_tokens)} remaining tokens into {num_rooms} rooms...")

        for i, token in enumerate(remaining_tokens):
            if len(token) < 5:
                continue
            # Round-robin distribution into the rooms
            assigned_room = new_rooms[i % num_rooms]
            bot = VoiceClone(token, assigned_room)
            self.bots.append(bot)
            logger.info(Fore.BLUE + f"[*] Bot {leader_count + i + 1} → Room {assigned_room}")
            asyncio.create_task(self.safe_start_bot(bot, token))
            if i < len(remaining_tokens) - 1 and delay > 0:
                print(Fore.BLACK + Style.BRIGHT + f"[*] Waiting {delay}s... ({leader_count + i + 1}/{total})")
                await asyncio.sleep(delay)

        print(Fore.GREEN + f"\n[+] DONE! Distributed all {total} tokens.")

    async def shutdown(self) -> None:
        """Close all bots."""
        print(Fore.RED + "\n[!] Shutting down all bots...")
        for bot in self.bots:
            await bot.close()

    async def control_loop(self) -> None:
        """Control menu (non-blocking)."""
        while True:
            print(Fore.MAGENTA + "\n--- CONTROL MENU ---")
            print("1. Toggle Mic (Mute/Unmute All)")
            print("2. Toggle Cam (On/Off All)")
            print("3. Toggle Deaf (On/Off All)")
            print("4. Spam Reaction (Specific Message)")
            print("5. Rename All Bots (Change Nick)")
            print("6. Exit")
            
            # Run input in an executor so it doesn't block the loop
            choice = await self.loop.run_in_executor(None, input, Fore.YELLOW + "Choice: ")
            choice = choice.strip()

            if choice == '1':
                await self.toggle_all(mute_toggle=True)
            elif choice == '2':
                await self.toggle_all(cam_toggle=True)
            elif choice == '3':
                await self.toggle_all(deaf_toggle=True)
            elif choice == '4':
                try:
                    raw = await self.loop.run_in_executor(None, input, "Enter ChannelID MessageID Emoji (space separated): ")
                    parts = raw.strip().split()
                    if len(parts) < 3:
                        print(Fore.RED + "Missing arguments! Format: <ChannelID> <MessageID> <Emoji>")
                        continue
                    cid, mid, emj = int(parts[0]), int(parts[1]), parts[2]
                    asyncio.create_task(self.spam_reaction(cid, mid, emj))
                except ValueError:
                    print(Fore.RED + "Invalid ID format.")
            elif choice == '5':
                new_nick = await self.loop.run_in_executor(None, input, "Enter new nickname (or 'reset'): ")
                asyncio.create_task(self.rename_all(new_nick.strip()))
            elif choice == '6':
                await self.shutdown()
                break
            else:
                print(Fore.RED + "Invalid choice.")


# -----------------------------------------------------------------------------
# MAIN ENTRY
# -----------------------------------------------------------------------------
from colorama import Style

async def main():
    os.system('cls' if os.name == 'nt' else 'clear')
    print(Fore.MAGENTA + BANNER)
    
    manager = BotManager()
    manager.load_tokens()

    if not manager.tokens:
        print(Fore.RED + "No tokens found!")
        return

    # --- Choose mode ---
    print(Fore.CYAN + "\nChoose a run mode:")
    print(Fore.WHITE + "  1. Normal Mode  - Enter channels, split bots evenly")
    print(Fore.WHITE + "  2. Auto-Room    - 5 leaders join the lobby -> server bot creates rooms -> distribute the rest")
    mode = await asyncio.get_event_loop().run_in_executor(None, input, Fore.YELLOW + "Mode (1/2): ")
    mode = mode.strip()

    # --- Option: Turbo Login ---
    print(Fore.CYAN + "Enable Turbo Login (3s delay) or Safe Mode (8s)? (y/N):")
    turbo_choice = await asyncio.get_event_loop().run_in_executor(None, input, "> ")
    delay_time = 3 if turbo_choice.strip().lower() == 'y' else 8

    if mode == '2':
        # ===== AUTO-ROOM MODE =====
        print(Fore.CYAN + "\n--- AUTO-ROOM MODE ---")
        print(Fore.CYAN + "Enter the Lobby Channel ID (the channel the 5 leaders join):")
        try:
            lobby_str = await asyncio.get_event_loop().run_in_executor(None, input, "> ")
            lobby_id = int(lobby_str.strip())
        except ValueError:
            print(Fore.RED + "Invalid ID!")
            return

        print(Fore.CYAN + "Number of leaders (default 5):")
        leader_str = await asyncio.get_event_loop().run_in_executor(None, input, "> ")
        leader_count = 5
        if leader_str.strip().isdigit():
            leader_count = int(leader_str.strip())
            if leader_count < 1:
                leader_count = 5

        print(Fore.GREEN + f"\n[+] Lobby: {lobby_id} | Leader: {leader_count} | Delay: {delay_time}s")
        print(Fore.GREEN + f"[+] The remaining tokens ({len(manager.tokens) - leader_count}) will be distributed afterwards.")

        # Start auto-room trong background
        asyncio.create_task(manager.auto_room_mode(lobby_id, leader_count, delay_time))

    else:
        # ===== NORMAL MODE =====
        print(Fore.CYAN + "\nEnter Voice Channel IDs (space separated):")
        print(Fore.BLACK + Style.BRIGHT + "VD: 123456789 987654321 555666777")
        try:
            cid_str = await asyncio.get_event_loop().run_in_executor(None, input, "> ")
            channel_ids = [int(cid.strip()) for cid in cid_str.strip().split() if cid.strip()]
            
            if not channel_ids:
                print(Fore.RED + "No channel ID entered!")
                return
            
            manager.channel_ids = channel_ids
            print(Fore.GREEN + f"[+] Entered {len(channel_ids)} channel(s): {channel_ids}")
            
            # Show the bot distribution
            print(Fore.YELLOW + f"[*] {len(manager.tokens)} bots will be split evenly across {len(channel_ids)} channels")
            for i, cid in enumerate(channel_ids):
                bot_count = len([j for j in range(len(manager.tokens)) if j % len(channel_ids) == i])
                print(Fore.BLACK + Style.BRIGHT + f"    Channel {cid}: ~{bot_count} bot")
                
        except ValueError:
            print(Fore.RED + "Invalid ID format. Enter numbers only, separated by spaces.")
            return

        # Start bots in background
        print(Fore.YELLOW + f"[*] Starting bots (Delay: {delay_time}s)...")
        asyncio.create_task(manager.start_all(delay=delay_time))

    # Start control loop (shared by both modes)
    try:
        await manager.control_loop()
    except KeyboardInterrupt:
        pass
    finally:
        await manager.shutdown()
        # Wait a bit for connections to close cleanly
        await asyncio.sleep(1)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nGoodbye.")