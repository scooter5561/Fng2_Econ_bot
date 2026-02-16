import discord
from discord.ext import commands, tasks
import asyncio
import re
import os
import threading
from econlib3 import ECon
import queue
from dotenv import load_dotenv
load_dotenv()
import time
import concurrent.futures
import asyncio

class TeeworldsDiscordBridge:
    def __init__(self, bot: commands.Bot, econ_ip: str, econ_port: int, re_chat: str,
                 re_status: str, name: str, active_channel: int, display_mode="nopoints"):
        self.bot = bot
        self.econ_ip = econ_ip
        self.econ_port = econ_port
        self.econ_pass = os.getenv("ECON_PASS")
        self.RE_STATUS = re_status
        self.RE_CHAT = re_chat
        self.display_mode = display_mode
        self.active_channel_id = active_channel
        self.name = name

        self.Players = {}
        self.message_list = []
        self.message_num = 0
        self.delete_messages = False
        self.header_message = None

        self.econ_queue = queue.Queue()
        self.safe_connect()
        print(f"[ECon] Connected to {self.name} at {self.econ_port}")
        self.econ.authed = True
        self.econ.sendline(self.econ.pwd)
        #self.econ.say("Discord Chat Link connected!")
        
    async def start(self):
        async def safe_task(coro, name):
            while True:
                try:
                    await coro()
                except Exception as e:
                    print(f"[Bridge:{self.econ_port}] {name} crashed: {e}")
                    await asyncio.sleep(5)
        asyncio.create_task(safe_task(self.econ_reader, "econ_reader"))
        asyncio.create_task(safe_task(self.econ_loop, "econ_loop"))
        asyncio.create_task(safe_task(self.header_refresher, "header_refresher"))
        
    async def econ_reader(self):
        while True:
            try:
                line = await asyncio.to_thread(self.econ.getline)
                
                if line:
                    self.econ_queue.put(line)
                else:
                    raise ConnectionResetError("ECON getline returned None")

            except (ConnectionResetError, ConnectionError) as e:
                print(f"[ECon:{self.econ_port}] {e}, retrying in 5s...")
                await asyncio.sleep(5)
                try:
                    self.econ = await asyncio.to_thread(ECon, self.econ_pass, self.econ_ip, self.econ_port)
                    self.econ.authed = True
                    await asyncio.to_thread(self.econ.sendline, self.econ.pwd)
                    print(f"[ECon:{self.econ_port}] Reconnected successfully.")
                except Exception as conn_err:
                    print(f"[ECon:{self.econ_port}] Reconnect failed: {conn_err}")

            except Exception as e:
                print(f"[ECon:{self.econ_port}] Unexpected reader error: {e}")
                await asyncio.sleep(2)

    async def clear_thread(self):
        channel = self.bot.get_channel(self.active_channel_id)
        try:
            async for msg in channel.history(limit=None):
                await msg.delete()
            print(f"[Discord] Cleared all messages in channel {channel.name}")
        except discord.Forbidden:
            print("[Discord] Missing permissions to delete messages!")
        except Exception as e:
            print(f"[Discord] Error clearing messages: {e}")

    def build_scoreboard_embed(self):
        if not self.Players:
            table_text = "```\nNo players online.\n```"
        else:
            if self.display_mode == "points":
                sorted_players = sorted(self.Players.items(), key=lambda x: int(x[1]) if str(x[1]).isdigit()\
or (str(x[1]).startswith('-') and str(x[1])[1:].isdigit()) else 0, reverse=True)
                name_width = max(len(name) for name, _ in sorted_players)
                lines = [f"{'Player'.ljust(name_width)} | Score", "-" * (name_width + 9)]
                for name, score in sorted_players:
                    lines.append(f"{name.ljust(name_width)} | {score}")
                table_text = "```\n" + "\n".join(lines) + "\n```"

            else:  # nopoints mode — just list names alphabetically
                sorted_names = sorted(self.Players.keys(), key=str.lower)
                name_width = max(len(name) for name in sorted_names)
                lines = [f"{'Players'.ljust(name_width)}", "-" * name_width]
                for name in sorted_names:
                    lines.append(name)
                table_text = "```\n" + "\n".join(lines) + "\n```"

        embed = discord.Embed(
            title=f"Current Players: {len(self.Players)}",
            description=table_text,
            color=discord.Color.gold()
        )
        embed.set_footer(text=f"Live Player Count")
        return embed

    async def update_header(self):
        channel = self.bot.get_channel(self.active_channel_id)
        embed = self.build_scoreboard_embed()
        if self.header_message is None:
            self.header_message = await channel.send(embed=embed)
        else:
            try:
                await self.header_message.edit(embed=embed)
            except discord.NotFound:
                self.header_message = await channel.send(embed=embed)
            except discord.Forbidden:
                print("[Discord] Missing permissions to edit message!")
            except Exception as e:
                print(f"[Discord] Unexpected error editing header: {e}")

    
    async def header_refresher(self, interval=5):
        await self.bot.wait_until_ready()
        
        channel = None
        for _ in range(10):
            channel = self.bot.get_channel(self.active_channel_id)
            if channel:
                break
            await asyncio.sleep(1)

        if not channel:
            print(f"[Discord:{self.econ_port}] Channel not found, skipping header refresher.")
            return

        # Optional: clear old messages once at start
        try:
            async for msg in channel.history(limit=None):
                await msg.delete()
            print(f"[Discord:{self.econ_port}] Cleared old messages in {channel.name}")
        except Exception as e:
            print(f"[Discord:{self.econ_port}] Failed to clear messages: {e}")

        while True:
            try:
                self.Players = {}
                await asyncio.to_thread(self.econ.sendline, "status")
                await asyncio.sleep(5)
                await self.update_header()
            except Exception as e:
                print(f"[Discord:{self.econ_port}] Header update error: {e}")

            await asyncio.sleep(interval)
    async def handle_message(self, message: discord.Message):
        if message.channel.id != self.active_channel_id:
            return
        if message.author.bot:
            return

        player_name = message.author.nick or message.author.global_name or message.author.name
        chat_text = message.content

        await asyncio.to_thread(self.econ.say, f"Discord: {player_name}: {chat_text}")

        self.message_list.append(message)
        self.message_num += 1
        if self.message_num > 14 and not self.delete_messages:
            self.delete_messages = True
        if self.delete_messages:
            try:
                await self.message_list[0].delete()
            except discord.NotFound:
                pass
            except Exception as e:
                print(f"[Discord:{self.econ_port}] Failed to delete message: {e}")
            del self.message_list[0]
    
    async def econ_loop(self):
        await self.bot.wait_until_ready()
        channel = self.bot.get_channel(self.active_channel_id)

        while True:
            try:
                try:
                    line = self.econ_queue.get(timeout=0.1)
                except queue.Empty:
                    await asyncio.sleep(0.05)
                    continue

                mchat = re.match(self.RE_CHAT, line)
                list_players = re.match(self.RE_STATUS, line)

                if mchat:
                    player_id, player_name, chat_text = mchat.groups()
                    try:
                        msg = await channel.send(f"```ini\n[{player_name}]: {chat_text}\n```")
                        self.message_list.append(msg)
                        self.message_num += 1
                    except Exception as e:
                        print(f"[Discord:{self.econ_port}] Failed to send message: {e}")

                    if self.message_num > 14 and not self.delete_messages:
                        self.delete_messages = True
                    if self.delete_messages:
                        try:
                            await self.message_list[0].delete()
                        except discord.NotFound:
                            pass
                        except Exception as e:
                            print(f"[Discord:{self.econ_port}] Failed to delete message: {e}")
                        del self.message_list[0]

                elif list_players:
                    try:
                        name = list_players.group(4)
                        score = list_players.group(5)
                        self.Players[name] = score
                    except Exception:
                        self.Players[name] = 0

            except Exception as e:
                print(f"[EconLoop:{self.econ_port}] Error parsing line: {e}")
                await asyncio.sleep(0.5)

            await asyncio.sleep(0.05)
    
    async def safe_notify(self, text: str):
        try:
            channel = self.bot.get_channel(self.active_channel_id)
            await channel.send(f"⚠️ {text}")
        except Exception as e:
            print(f"[Notify:{self.econ_port}] Failed to send notice: {e}")
    
    def safe_connect(self):
        while True:
            try:
                self.econ = ECon(self.econ_pass, self.econ_ip, self.econ_port)
                self.econ.authed = True
                self.econ.sendline(self.econ.pwd)
                print(f"[ECon:{self.econ_port}] Successfully connected to server.")
                break  # exit loop if success
            except Exception as e:
                print(f"[ECon:{self.econ_port}] Failed to connect to: {self.name} | {e}. Retrying in 5s...")
                time.sleep(5)
    
    async def safe_connect_async(self):
        while True:
            try:
                self.econ = ECon(self.econ_pass, self.econ_ip, self.econ_port)
                self.econ.authed = True
                self.econ.sendline(self.econ.pwd)
                print(f"[ECon:{self.econ_port}] Connected successfully.")
                break
            except Exception as e:
                print(f"[ECon:{self.econ_port}] Failed to connect: {e}. Retrying in 5s...")
                await asyncio.sleep(5)
    
intents = discord.Intents.default()
intents.members = True
intents.message_content = True
bot = commands.Bot(command_prefix="!", intents=intents)
bot.remove_command('help')
@bot.event
async def on_error(event, *args, **kwargs):
    import traceback
    print(f"[Discord] Error in event '{event}': {traceback.format_exc()}")
@bot.event
async def on_ready():
    print(f"{bot.user} connected!")
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=50)
    asyncio.get_running_loop().set_default_executor(executor)
    for server in servers:
        await server.start()
@bot.event
async def on_message(message: discord.Message):
    for server in servers:
        if message.channel.id == server.active_channel_id:
            await server.handle_message(message)

# Define servers
servers = [
    TeeworldsDiscordBridge(bot,
        econ_ip=IP, #REPLACE THIS WITH THE IP TO CONNECT TO (usually the main ip of the server) string format
        econ_port=PORT, #REPLACE THIS WITH THE ECON PORT (ec_port) THAT YOU SET IN YOUR SERVER CONFIG integer format
        re_chat=r"\[chat\]: (\d+):-?\d+:(.+?): (.*)", #this is the formatting of fng servers, some other gametypes may have different formatting
        re_status=r"\[Server\]: id=(-?\d+) addr=(.+):(\d+) name='(.*)' score=(-?\d+).*", #this is the formatting of fng servers, some other gametypes may have different formatting
        active_channel=CHANNEL_ID, #REPLACE THIS WITH THE CHANNEL ID OF THE DISCORD CHANNEL OR THREAD YOU WANT TO BE USED AS THE LINKED CHAT CHANNEL integer format
        name = 'FNG',
        display_mode="points" #points or nopoints to sort scoreboard by points or name
    )
    #more go here
]

bot.run(os.getenv("DISCORD_TOKEN"))