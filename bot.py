import json
import os
import asyncio
from threading import Thread
import time
import discord
from discord import app_commands
from discord.ext import commands, tasks
from flask import Flask
import motor.motor_asyncio

# --- CONFIGURATION ---
BOT_TOKEN = os.environ.get("BOT_TOKEN")
MONGO_URI = os.environ.get("MONGO_URI")
LOG_CHANNEL_ID = int(os.environ.get("LOG_CHANNEL_ID", 0))
TEST_GUILD_ID = int(os.environ["GUILD_ID"])  # server where slash commands are registered
TOTAL_CHANNELS = 40
DEFAULT_MINUTES = 98
MAP_NAME = os.environ.get("MAP_NAME") or "B2"
CMD = MAP_NAME.lower()
TRACKER_TITLE = os.environ.get("TRACKER_TITLE") or "🚇 B2 Subway Line — Jr. Wraith Channel Tracker"
HELPER_ROLE_NAME = os.environ.get("HELPER_ROLE") or f"{MAP_NAME} Helper"
AUTO_DELETE_SECONDS = 5
# ---------------------

# --- MONGODB SETUP ---
mongo_client = motor.motor_asyncio.AsyncIOMotorClient(MONGO_URI)
db = mongo_client[f"{CMD}_subway_db"]
state_collection = db[f"{CMD}_board_state"]

# --- KEEP-ALIVE WEB SERVER ---
app = Flask("")

@app.route("/")
def home():
    return f"{MAP_NAME} Subway Unified Tracker Bot is online with MongoDB!"

def run_web():
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port)

def keep_alive():
    t = Thread(target=run_web)
    t.start()
# -----------------------------

intents = discord.Intents.default()
intents.message_content = True
intents.members = True
bot = commands.Bot(command_prefix="!", intents=intents)

channel_data = {}
tracker_message_info = {"channel_id": None, "message_id": None}
current_page = 1
data_lock = asyncio.Lock()


async def send_audit_log(text: str):
    if not LOG_CHANNEL_ID:
        return
    try:
        log_channel = bot.get_channel(LOG_CHANNEL_ID)
        if not log_channel:
            log_channel = await bot.fetch_channel(LOG_CHANNEL_ID)
        if log_channel:
            now_ts = int(time.time())
            await log_channel.send(f"<t:{now_ts}:T> [{MAP_NAME}] {text}")
    except Exception as e:
        print(f"[Audit Log Error]: {e}")


def is_helper(member: discord.Member) -> bool:
    if member.guild_permissions.administrator:
        return True
    return any(role.name == HELPER_ROLE_NAME for role in member.roles)


async def save_data():
    try:
        str_channels = {str(k): v for k, v in channel_data.items()}
        await state_collection.update_one(
            {"_id": "state"},
            {
                "$set": {
                    "channels": str_channels,
                    "tracker": tracker_message_info,
                    "current_page": current_page,
                }
            },
            upsert=True
        )
    except Exception as e:
        print(f"[save_data] Failed to save to MongoDB: {e}")


async def load_data():
    global channel_data, tracker_message_info, current_page
    try:
        doc = await state_collection.find_one({"_id": "state"})
        if doc:
            raw_channels = doc.get("channels", {})
            channel_data = {int(k): v for k, v in raw_channels.items()}
            tracker_message_info = doc.get(
                "tracker", {"channel_id": None, "message_id": None}
            )
            current_page = doc.get("current_page", 1)
    except Exception as e:
        print(f"[load_data] Failed to load from MongoDB: {e}")


def format_duration(minutes: int) -> str:
    hours = minutes // 60
    rem = minutes % 60
    if hours and rem:
        return f"{hours}h {rem}m"
    if hours:
        return f"{hours}h"
    return f"{rem}m"


def trim_field_value(lines: list[str], limit: int = 1024) -> str:
    if not lines:
        return "—"
    out = []
    total = 0
    for line in lines:
        sep = 1 if out else 0
        if total + sep + len(line) > limit:
            break
        out.append(line)
        total += sep + len(line)
    return "\n".join(out) or "—"


def build_embed():
    now = int(time.time())
    embed = discord.Embed(
        title=TRACKER_TITLE,
        description=(
            "Use the **Dropdown** to switch channel pages (**1–10**, **11–20**,"
            " **21–30**, **31–40**).\n"
            "🟢 = Member | 🔴 = Non-Member | 🟠 = Unknown"
        ),
        color=discord.Color.green(),
    )

    # Groups of 10 channels per field. Discord caps each embed field at 1024
    # chars, and mentions/timestamps are long in raw form (~57 chars/line), so
    # a 20-line field silently overflowed and dropped channels past ~17.
    groups = {}

    for ch in range(1, TOTAL_CHANNELS + 1):
        info = channel_data.get(ch)
        if info and info["end_time"] > now:
            if info["type"] == "member":
                holder = f"<@{info['user_id']}>"
                queue_list = info.get("queue", [])
                dib_str = f" (Dibs <@{queue_list[0]}>)" if queue_list else ""
                entry = f"**{ch}:** 🟢 {holder} <t:{info['end_time']}:R>{dib_str}"
            else:
                name_label = info.get("name", "Non-Member")[:15]
                reporter = f"<@{info['user_id']}>"
                entry = f"**{ch}:** 🔴 {name_label} {reporter} <t:{info['end_time']}:R>"
        else:
            if ch in channel_data:
                del channel_data[ch]
            entry = f"**{ch}:** 🟠 *Unknown*"

        groups.setdefault((ch - 1) // 10, []).append(entry)

    def add_group(idx):
        start = idx * 10 + 1
        end = min(start + 9, TOTAL_CHANNELS)
        embed.add_field(
            name=f"Channels {start} – {end}",
            value=trim_field_value(groups.get(idx, [])),
            inline=True,
        )

    # Two columns: left = 1–10 then 11–20, right = 21–30 then 31–40.
    # The blank non-inline field forces the second pair onto a new row.
    half = (len(groups) + 1) // 2
    for row in range(half):
        if row:
            embed.add_field(name="​", value="​", inline=False)
        add_group(row)
        if row + half in groups:
            add_group(row + half)
    embed.set_footer(text="Timers automatically clear when they hit 0.")
    return embed


async def update_tracker_message():
    await save_data()

    ch_id = tracker_message_info.get("channel_id")
    msg_id = tracker_message_info.get("message_id")
    if not ch_id or not msg_id:
        return

    channel = bot.get_channel(ch_id)
    if not channel:
        return

    try:
        msg = await channel.fetch_message(msg_id)
        await msg.edit(embed=build_embed(), view=TrackerView(page=current_page))
    except (discord.NotFound, discord.Forbidden):
        tracker_message_info["channel_id"] = None
        tracker_message_info["message_id"] = None
        await save_data()


async def auto_delete_msg(msg):
    try:
        await asyncio.sleep(AUTO_DELETE_SECONDS)
        await msg.delete()
    except Exception:
        pass


async def auto_delete_interaction(interaction: discord.Interaction):
    try:
        await asyncio.sleep(AUTO_DELETE_SECONDS)
        await interaction.delete_original_response()
    except Exception as e:
        print(f"[auto_delete_interaction ERROR]: {type(e).__name__}: {e}")


# --- VIEWS & MODALS ---

class DibsApprovalView(discord.ui.View):
    def __init__(self, ch_num: int, owner_id: int, requester_id: int):
        super().__init__(timeout=60)
        self.ch_num = ch_num
        self.owner_id = owner_id
        self.requester_id = requester_id
        self.message = None

    async def on_timeout(self):
        timed_out = False
        async with data_lock:
            info = channel_data.get(self.ch_num)
            if info and info.get("pending_dib") == self.requester_id:
                info.pop("pending_dib", None)
                timed_out = True
        
        if timed_out:
            await send_audit_log(f"⏳ Dibs request from <@{self.requester_id}> for **Ch {self.ch_num}** (Owned by <@{self.owner_id}>) timed out.")

        if self.message:
            try:
                await self.message.delete()
            except Exception:
                pass

    @discord.ui.button(label="✅ Accept", style=discord.ButtonStyle.success)
    async def accept_dibs(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.owner_id:
            await interaction.response.send_message("❌ Only the current channel owner can approve dibs.", ephemeral=True)
            asyncio.create_task(auto_delete_interaction(interaction))
            return

        now = int(time.time())
        async with data_lock:
            info = channel_data.get(self.ch_num)
            if not info or info.get("end_time", 0) <= now or info.get("user_id") != self.owner_id:
                try:
                    await interaction.message.delete()
                except Exception:
                    pass
                await interaction.response.send_message("❌ This channel is no longer active or yours.", ephemeral=True)
                asyncio.create_task(auto_delete_interaction(interaction))
                return

            info.pop("pending_dib", None)

            if "queue" not in info:
                info["queue"] = []

            if self.requester_id in info["queue"]:
                try:
                    await interaction.message.delete()
                except Exception:
                    pass
                await interaction.response.send_message(f"ℹ️ <@{self.requester_id}> is already in the dibs queue for **Ch {self.ch_num}**.", ephemeral=True)
                asyncio.create_task(auto_delete_interaction(interaction))
                return

            info["queue"].append(self.requester_id)

        await interaction.response.send_message(f"✅ <@{self.owner_id}> accepted dibs for <@{self.requester_id}> on **Ch {self.ch_num}**!", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))

        try:
            await interaction.message.delete()
        except Exception:
            pass

        await send_audit_log(f"✅ <@{self.owner_id}> accepted dibs for <@{self.requester_id}> on **Ch {self.ch_num}**.")
        await update_tracker_message()

    @discord.ui.button(label="❌ Decline", style=discord.ButtonStyle.danger)
    async def decline_dibs(self, interaction: discord.Interaction, button: discord.ui.Button):
        if interaction.user.id != self.owner_id:
            await interaction.response.send_message("❌ Only the current channel owner can decline dibs.", ephemeral=True)
            asyncio.create_task(auto_delete_interaction(interaction))
            return

        async with data_lock:
            info = channel_data.get(self.ch_num)
            if info:
                info.pop("pending_dib", None)

        await interaction.response.send_message(f"❌ <@{self.owner_id}> declined dibs request from <@{self.requester_id}> for **Ch {self.ch_num}**.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))

        try:
            await interaction.message.delete()
        except Exception:
            pass

        await send_audit_log(f"❌ <@{self.owner_id}> declined dibs request from <@{self.requester_id}> for **Ch {self.ch_num}**.")


class EditTimerModal(discord.ui.Modal, title="Edit Remaining Channel Time"):
    minutes_input = discord.ui.TextInput(
        label=f"Minutes Remaining (1 to {DEFAULT_MINUTES})",
        placeholder="e.g., 45",
        min_length=1,
        max_length=2,
        required=True,
    )

    def __init__(self, ch_num: int):
        super().__init__()
        self.ch_num = ch_num

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        try:
            mins = int(self.minutes_input.value)
            if mins < 1 or mins > DEFAULT_MINUTES:
                msg = await interaction.followup.send(f"❌ Enter between 1 and {DEFAULT_MINUTES}.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return
        except ValueError:
            msg = await interaction.followup.send("❌ Enter a valid number.", wait=True)
            asyncio.create_task(auto_delete_msg(msg))
            return

        now = int(time.time())
        async with data_lock:
            if self.ch_num not in channel_data:
                msg = await interaction.followup.send("❌ Channel no longer active.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return
            old_end = channel_data[self.ch_num]["end_time"]
            old_mins = max(0, round((old_end - now) / 60))
            channel_data[self.ch_num]["end_time"] = now + (mins * 60)

        msg = await interaction.followup.send(f"⏱️ <@{interaction.user.id}> updated **Ch {self.ch_num}** to **{mins}m**.", wait=True)
        asyncio.create_task(auto_delete_msg(msg))
        await send_audit_log(f"⏱️ <@{interaction.user.id}> updated **Ch {self.ch_num}** remaining time from **{old_mins}m** to **{mins}m**.")
        await update_tracker_message()


class CombinedDibsModal(discord.ui.Modal, title="Dibs Management"):
    input_field = discord.ui.TextInput(
        label="Channel # (to claim) OR type 'cancel'",
        placeholder="e.g., 14 or cancel",
        min_length=1,
        max_length=6,
        required=True,
    )

    async def on_submit(self, interaction: discord.Interaction):
        val = self.input_field.value.strip().lower()

        if val in ["cancel", "c", "remove"]:
            await interaction.response.defer(ephemeral=True)
            removed = []
            async with data_lock:
                for ch, info in channel_data.items():
                    if info.get("type") == "member":
                        if "queue" in info and interaction.user.id in info["queue"]:
                            info["queue"].remove(interaction.user.id)
                            removed.append(ch)
                        if info.get("pending_dib") == interaction.user.id:
                            info.pop("pending_dib", None)
                            removed.append(ch)

            if removed:
                unique_chs = sorted(list(set(removed)))
                ch_list = ", ".join([f"**Ch {ch}**" for ch in unique_chs])
                msg = await interaction.followup.send(f"✅ Removed your dibs/pending requests from {ch_list}.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                await send_audit_log(f"🗑️ <@{interaction.user.id}> cancelled their dibs/pending request on {ch_list}.")
                await update_tracker_message()
            else:
                msg = await interaction.followup.send("ℹ️ You have no active dibs or pending requests to cancel.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
            return

        try:
            ch = int(val)
            if ch < 1 or ch > TOTAL_CHANNELS:
                await interaction.response.send_message(f"❌ Enter between 1 and {TOTAL_CHANNELS}.", ephemeral=True)
                asyncio.create_task(auto_delete_interaction(interaction))
                return
        except ValueError:
            await interaction.response.send_message("❌ Enter a valid channel number or 'cancel'.", ephemeral=True)
            asyncio.create_task(auto_delete_interaction(interaction))
            return

        now = int(time.time())
        owner_id = None
        
        async with data_lock:
            for c, info in channel_data.items():
                if info.get("type") == "member":
                    if interaction.user.id in info.get("queue", []):
                        await interaction.response.send_message("❌ You already have active dibs on another channel! You can only hold one dib at a time.", ephemeral=True)
                        asyncio.create_task(auto_delete_interaction(interaction))
                        return
                    if info.get("pending_dib") == interaction.user.id:
                        await interaction.response.send_message("❌ You already have a pending dibs request waiting for approval on another channel!", ephemeral=True)
                        asyncio.create_task(auto_delete_interaction(interaction))
                        return

            info = channel_data.get(ch)
            if not info or info["end_time"] <= now or info["type"] == "non_member":
                await interaction.response.send_message("ℹ️ Channel is unknown or non-member! Claim it directly.", ephemeral=True)
                asyncio.create_task(auto_delete_interaction(interaction))
                return

            if info["user_id"] == interaction.user.id:
                await interaction.response.send_message("❌ You already own this channel!", ephemeral=True)
                asyncio.create_task(auto_delete_interaction(interaction))
                return

            if info.get("pending_dib"):
                await interaction.response.send_message("⚠️ There is already a pending dibs request for this channel. Please wait until it is processed.", ephemeral=True)
                asyncio.create_task(auto_delete_interaction(interaction))
                return

            info["pending_dib"] = interaction.user.id
            owner_id = info["user_id"]

        await interaction.response.send_message(f"⏳ Sent a dibs request to <@{owner_id}> for **Ch {ch}**.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))
        await send_audit_log(f"🙋 <@{interaction.user.id}> requested dibs on **Ch {ch}** (Owned by <@{owner_id}>).")

        view = DibsApprovalView(ch, owner_id, interaction.user.id)
        msg = await interaction.channel.send(
            f"🔔 <@{owner_id}>, <@{interaction.user.id}> is requesting dibs for **Ch {ch}**. Do you accept or decline?",
            view=view
        )
        view.message = msg


class NonMemberTimerModal(discord.ui.Modal, title="Log / Clear Non-Member Timer"):
    ch_input = discord.ui.TextInput(
        label=f"Channel Number (1 to {TOTAL_CHANNELS})",
        placeholder="e.g., 14",
        min_length=1,
        max_length=2,
        required=True,
    )
    mins_input = discord.ui.TextInput(
        label="Minutes OR type 'clear'",
        placeholder="e.g., 30 or clear",
        min_length=1,
        max_length=5,
        required=True,
    )
    name_input = discord.ui.TextInput(
        label="Non-Member Name (Optional)",
        placeholder="Defaults to Non-Member if blank",
        min_length=0,
        max_length=25,
        required=False,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        try:
            ch = int(self.ch_input.value)
            if ch < 1 or ch > TOTAL_CHANNELS:
                msg = await interaction.followup.send(f"❌ Enter between 1 and {TOTAL_CHANNELS}.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return
        except ValueError:
            msg = await interaction.followup.send("❌ Enter a valid channel number.", wait=True)
            asyncio.create_task(auto_delete_msg(msg))
            return

        mins_val = self.mins_input.value.strip().lower()
        if mins_val in ["clear", "c", "remove", "delete"]:
            old_name = "Non-Member"
            async with data_lock:
                current = channel_data.get(ch)
                if current and current.get("type") == "non_member":
                    old_name = current.get("name", "Non-Member")
                    del channel_data[ch]
                    cleared = True
                else:
                    cleared = False

            if cleared:
                msg = await interaction.followup.send(f"🧹 Cleared non-member timer for **Ch {ch}**.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                await send_audit_log(f"🧹 <@{interaction.user.id}> cleared non-member timer (**{old_name}**) for **Ch {ch}**.")
                await update_tracker_message()
            else:
                msg = await interaction.followup.send(f"ℹ️ **Ch {ch}** does not have an active non-member timer.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
            return

        try:
            mins = int(mins_val)
            if mins < 1:
                msg = await interaction.followup.send("❌ Minutes must be at least 1.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return
        except ValueError:
            msg = await interaction.followup.send("❌ Enter valid minutes or 'clear'.", wait=True)
            asyncio.create_task(auto_delete_msg(msg))
            return

        nm_name = self.name_input.value.strip()
        if not nm_name:
            nm_name = "Non-Member"

        now = int(time.time())
        async with data_lock:
            current = channel_data.get(ch)
            if current and current["end_time"] > now and current.get("type") == "member":
                msg = await interaction.followup.send(f"❌ Cannot log non-member timer: **Ch {ch}** currently has an active member claim!", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return

            channel_data[ch] = {
                "type": "non_member",
                "name": nm_name,
                "user_id": interaction.user.id,
                "end_time": now + (mins * 60)
            }

        msg = await interaction.followup.send(f"🔴 <@{interaction.user.id}> logged **{nm_name}** timer for **Ch {ch}** (**{mins}m**).", wait=True)
        asyncio.create_task(auto_delete_msg(msg))
        await send_audit_log(f"🔴 <@{interaction.user.id}> logged **{nm_name}** timer for **Ch {ch}** (**{mins}m**).")
        await update_tracker_message()


class HelperClearModal(discord.ui.Modal, title="Helper Management Option"):
    ch_input = discord.ui.TextInput(
        label=f"Channel Number (1 to {TOTAL_CHANNELS})",
        placeholder="e.g., 14",
        min_length=1,
        max_length=2,
        required=True,
    )
    action_input = discord.ui.TextInput(
        label="Type 1 (Full Reset) or 2 (Dibs Only)",
        placeholder="1 = Channel | 2 = Dibs",
        default="1",
        min_length=1,
        max_length=5,
        required=True,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        try:
            ch = int(self.ch_input.value)
            val = self.action_input.value.strip().lower()
            if ch < 1 or ch > TOTAL_CHANNELS:
                return
        except ValueError:
            return

        async with data_lock:
            if ch not in channel_data:
                msg = await interaction.followup.send("ℹ️ Channel already unknown.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return
            if val in ["2", "dibs", "dib"] and channel_data[ch].get("type") == "member":
                channel_data[ch]["queue"] = []
                channel_data[ch].pop("pending_dib", None)
                msg_text = f"🛡️ Cleared dibs for **Ch {ch}**."
                audit_text = f"🛡️ [Staff] <@{interaction.user.id}> cleared dibs queue for **Ch {ch}**."
            else:
                del channel_data[ch]
                msg_text = f"🛡️ Reset **Ch {ch}** to unknown."
                audit_text = f"🛡️ [Staff] <@{interaction.user.id}> reset **Ch {ch}** to unknown."

        msg = await interaction.followup.send(msg_text, wait=True)
        asyncio.create_task(auto_delete_msg(msg))
        await send_audit_log(audit_text)
        await update_tracker_message()


class HelperAssignModal(discord.ui.Modal, title="Helper: Assign Member"):
    ch_input = discord.ui.TextInput(
        label=f"Channel Number (1 to {TOTAL_CHANNELS})",
        placeholder="e.g., 5",
        min_length=1,
        max_length=2,
        required=True,
    )
    user_input = discord.ui.TextInput(
        label="Member User ID or Mention",
        placeholder="e.g., 123456789012345678",
        min_length=15,
        max_length=22,
        required=True,
    )
    mins_input = discord.ui.TextInput(
        label="Duration in Minutes",
        placeholder=f"Default is {DEFAULT_MINUTES}",
        default=str(DEFAULT_MINUTES),
        min_length=1,
        max_length=3,
        required=True,
    )

    async def on_submit(self, interaction: discord.Interaction):
        await interaction.response.defer(ephemeral=True)
        try:
            ch = int(self.ch_input.value)
            mins = int(self.mins_input.value)
            raw_user = self.user_input.value.strip().replace("<@", "").replace(">", "").replace("!", "")
            user_id = int(raw_user)
            if ch < 1 or ch > TOTAL_CHANNELS or mins < 1:
                msg = await interaction.followup.send("❌ Invalid channel, user ID, or duration.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return
        except ValueError:
            msg = await interaction.followup.send("❌ Please enter valid numbers for channel, user ID, and minutes.", wait=True)
            asyncio.create_task(auto_delete_msg(msg))
            return

        member = interaction.guild.get_member(user_id)
        if not member:
            try:
                member = await interaction.guild.fetch_member(user_id)
            except Exception:
                msg = await interaction.followup.send("❌ Could not find that member in this server.", wait=True)
                asyncio.create_task(auto_delete_msg(msg))
                return

        now = int(time.time())
        async with data_lock:
            for c, info in list(channel_data.items()):
                if info.get("type") == "member" and info["user_id"] == member.id:
                    del channel_data[c]

            channel_data[ch] = {
                "type": "member",
                "user_id": member.id,
                "end_time": now + (mins * 60),
                "queue": [],
            }

        msg = await interaction.followup.send(f"🛡️ Manually assigned **Ch {ch}** to {member.mention} for **{mins}m**.", wait=True)
        asyncio.create_task(auto_delete_msg(msg))
        await send_audit_log(f"🛡️ [Staff] <@{interaction.user.id}> manually assigned **Ch {ch}** to {member.mention} for **{mins}m**.")
        await update_tracker_message()


class HelperActionSelectView(discord.ui.View):
    def __init__(self):
        super().__init__(timeout=60)

    @discord.ui.select(
        placeholder="Choose Helper Action...",
        options=[
            discord.SelectOption(label="Clear / Reset Channel", description="Reset channel or clear dibs", value="clear"),
            discord.SelectOption(label="Assign Member", description="Manually assign a channel to a member", value="assign")
        ]
    )
    async def select_action(self, interaction: discord.Interaction, select: discord.ui.Select):
        if not is_helper(interaction.user):
            await interaction.response.send_message(f"❌ Only **{HELPER_ROLE_NAME}** can use this.", ephemeral=True)
            asyncio.create_task(auto_delete_interaction(interaction))
            return

        if select.values[0] == "clear":
            await interaction.response.send_modal(HelperClearModal())
        elif select.values[0] == "assign":
            await interaction.response.send_modal(HelperAssignModal())


# --- VIEWS & BUTTONS ---

class ChannelPageSelect(discord.ui.Select):
    def __init__(self, page_num: int):
        options = [
            discord.SelectOption(label="Channels 1 – 10", value="1", default=(page_num == 1)),
            discord.SelectOption(label="Channels 11 – 20", value="2", default=(page_num == 2)),
            discord.SelectOption(label="Channels 21 – 30", value="3", default=(page_num == 3)),
            discord.SelectOption(label="Channels 31 – 40", value="4", default=(page_num == 4)),
        ]
        super().__init__(placeholder="Select Channel Group...", min_values=1, max_values=1, options=options, custom_id="channel_page_select", row=0)

    async def callback(self, interaction: discord.Interaction):
        global current_page
        current_page = int(self.values[0])
        await interaction.response.edit_message(embed=build_embed(), view=TrackerView(page=current_page))
        await save_data()


class ChannelButton(discord.ui.Button):
    def __init__(self, ch_num: int, is_taken: bool, row_num: int):
        super().__init__(
            label=f"Ch {ch_num}",
            style=discord.ButtonStyle.secondary if is_taken else discord.ButtonStyle.success,
            custom_id=f"claim_ch_{ch_num}",
            row=row_num
        )
        self.ch_num = ch_num

    async def callback(self, interaction: discord.Interaction):
        now = int(time.time())
        prev_ch = None
        overrode_nm = None

        async with data_lock:
            current = channel_data.get(self.ch_num)
            if current and current["end_time"] > now:
                if current["type"] == "member" and current["user_id"] != interaction.user.id:
                    await interaction.response.send_message(f"⚠️ Ch {self.ch_num} is claimed. Use Dibs!", ephemeral=True)
                    asyncio.create_task(auto_delete_interaction(interaction))
                    return
                elif current["type"] == "non_member":
                    overrode_nm = current.get("name", "Non-Member")
                elif current["type"] == "member" and current["user_id"] == interaction.user.id:
                    await interaction.response.send_message(f"ℹ️ You already hold Ch {self.ch_num}.", ephemeral=True)
                    asyncio.create_task(auto_delete_interaction(interaction))
                    return

            for ch, info in list(channel_data.items()):
                if info.get("type") == "member" and info["user_id"] == interaction.user.id:
                    prev_ch = ch
                    del channel_data[ch]

            channel_data[self.ch_num] = {
                "type": "member",
                "user_id": interaction.user.id,
                "end_time": now + (DEFAULT_MINUTES * 60),
                "queue": [],
            }

        await interaction.response.send_message(
            f"🚇 <@{interaction.user.id}> claimed **Ch {self.ch_num}** for **{format_duration(DEFAULT_MINUTES)}**!",
            ephemeral=True
        )
        asyncio.create_task(auto_delete_interaction(interaction))

        extra_notes = []
        if prev_ch:
            extra_notes.append(f"released **Ch {prev_ch}**")
        if overrode_nm:
            extra_notes.append(f"overrode non-member timer **{overrode_nm}**")
        note_str = f" *({', '.join(extra_notes)})*" if extra_notes else ""

        await send_audit_log(f"🟢 <@{interaction.user.id}> claimed **Ch {self.ch_num}** for **{format_duration(DEFAULT_MINUTES)}**{note_str}.")
        await update_tracker_message()


class CombinedDibsButton(discord.ui.Button):
    def __init__(self):
        super().__init__(label="🙋 Dibs (Claim/Cancel)", style=discord.ButtonStyle.success, custom_id="combined_dibs_btn", row=3)

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.send_modal(CombinedDibsModal())


class EditTimerButton(discord.ui.Button):
    def __init__(self):
        super().__init__(label="⏱️ Edit Timer", style=discord.ButtonStyle.primary, custom_id="edit_my_timer", row=3)

    async def callback(self, interaction: discord.Interaction):
        now = int(time.time())
        user_ch = next(
            (ch for ch, info in channel_data.items() if info.get("type") == "member" and info["user_id"] == interaction.user.id and info["end_time"] > now),
            None
        )
        if not user_ch:
            await interaction.response.send_message("❌ You don't have an active member channel claimed!", ephemeral=True)
            asyncio.create_task(auto_delete_interaction(interaction))
            return
        await interaction.response.send_modal(EditTimerModal(user_ch))


class LogNonMemberButton(discord.ui.Button):
    def __init__(self):
        super().__init__(label="🔴 Log Non-Member", style=discord.ButtonStyle.secondary, custom_id="log_non_member_btn", row=3)

    async def callback(self, interaction: discord.Interaction):
        await interaction.response.send_modal(NonMemberTimerModal())


class LeaveChannelButton(discord.ui.Button):
    def __init__(self):
        super().__init__(label="🚪 Leave Channel", style=discord.ButtonStyle.danger, custom_id="leave_my_channel", row=4)

    async def callback(self, interaction: discord.Interaction):
        now = int(time.time())
        released_ch = None
        next_user_id = None

        async with data_lock:
            user_ch = next(
                (ch for ch, info in channel_data.items() if info.get("type") == "member" and info["user_id"] == interaction.user.id),
                None
            )
            if not user_ch:
                await interaction.response.send_message("❌ You don't have a member channel claimed.", ephemeral=True)
                asyncio.create_task(auto_delete_interaction(interaction))
                return

            released_ch = user_ch
            info = channel_data[released_ch]
            queue_list = info.get("queue", [])

            if queue_list:
                next_user_id = queue_list.pop(0)
                channel_data[released_ch] = {
                    "type": "member",
                    "user_id": next_user_id,
                    "end_time": now + (DEFAULT_MINUTES * 60),
                    "queue": queue_list,
                }
            else:
                del channel_data[released_ch]

        if next_user_id:
            await interaction.response.send_message(
                f"🚪 <@{interaction.user.id}> released **Ch {released_ch}** ➡️ Automatically claimed by <@{next_user_id}> for **{format_duration(DEFAULT_MINUTES)}**!",
                ephemeral=True
            )
            asyncio.create_task(auto_delete_interaction(interaction))
            await send_audit_log(f"🚪 <@{interaction.user.id}> released **Ch {released_ch}** ➡️ Automatically passed to <@{next_user_id}> for **{format_duration(DEFAULT_MINUTES)}**.")
        else:
            await interaction.response.send_message(
                f"🚪 <@{interaction.user.id}> released **Ch {released_ch}**.",
                ephemeral=True
            )
            asyncio.create_task(auto_delete_interaction(interaction))
            await send_audit_log(f"🚪 <@{interaction.user.id}> released **Ch {released_ch}** (now unknown).")

        await update_tracker_message()


class HelperClearButton(discord.ui.Button):
    def __init__(self):
        super().__init__(label="🛡️ Helper Actions", style=discord.ButtonStyle.secondary, custom_id="helper_clear_btn", row=4)

    async def callback(self, interaction: discord.Interaction):
        if not is_helper(interaction.user):
            await interaction.response.send_message(f"❌ Only **{HELPER_ROLE_NAME}** can use this.", ephemeral=True)
            asyncio.create_task(auto_delete_interaction(interaction))
            return
        await interaction.response.send_message("Select helper action:", view=HelperActionSelectView(), ephemeral=True)


class TrackerView(discord.ui.View):
    def __init__(self, page: int = 1):
        super().__init__(timeout=None)
        now = int(time.time())
        self.add_item(ChannelPageSelect(page))

        start_ch = (page - 1) * 10 + 1
        end_ch = min(page * 10, TOTAL_CHANNELS)
        for idx, ch in enumerate(range(start_ch, end_ch + 1)):
            row_num = 1 + (idx // 5)
            is_taken = bool(channel_data.get(ch, {}).get("end_time", 0) > now)
            self.add_item(ChannelButton(ch, is_taken, row_num))

        self.add_item(CombinedDibsButton())
        self.add_item(EditTimerButton())
        self.add_item(LogNonMemberButton())
        self.add_item(LeaveChannelButton())
        self.add_item(HelperClearButton())


@tasks.loop(seconds=45)
async def cleanup_expired():
    now = int(time.time())
    updated = False
    audit_events = []

    async with data_lock:
        for ch, info in list(channel_data.items()):
            if info["end_time"] <= now:
                queue_list = info.get("queue", [])
                if queue_list and info.get("type") == "member":
                    old_user_id = info["user_id"]
                    next_user_id = queue_list.pop(0)
                    channel_data[ch] = {
                        "type": "member",
                        "user_id": next_user_id,
                        "end_time": now + (DEFAULT_MINUTES * 60),
                        "queue": queue_list,
                    }
                    audit_events.append(f"⏰ **Ch {ch}** (<@{old_user_id}>) expired ➡️ Automatically passed to <@{next_user_id}> for **{format_duration(DEFAULT_MINUTES)}**.")
                    updated = True
                else:
                    if info.get("type") == "member":
                        audit_events.append(f"⏰ **Ch {ch}** (<@{info['user_id']}>) timer expired and reset to unknown.")
                    else:
                        nm_name = info.get("name", "Non-Member")
                        audit_events.append(f"⏰ **Ch {ch}** non-member timer (**{nm_name}**) expired and reset to unknown.")
                    del channel_data[ch]
                    updated = True

    for event in audit_events:
        await send_audit_log(event)

    if updated:
        await update_tracker_message()


@bot.event
async def on_ready():
    await load_data()
    bot.add_view(TrackerView(page=current_page))
    
    try:
        guild_obj = discord.Object(id=TEST_GUILD_ID)
        bot.tree.copy_global_to(guild=guild_obj)
        await bot.tree.sync(guild=guild_obj)
        print(f"{MAP_NAME} Slash commands synced instantly to test guild ID: {TEST_GUILD_ID}")
    except Exception as e:
        print(f"Failed to sync {MAP_NAME} slash commands: {e}")

    if not cleanup_expired.is_running():
        cleanup_expired.start()
    print(f"{MAP_NAME} Bot logged in as {bot.user} with MongoDB persistence!")
    await update_tracker_message()


# --- SLASH COMMANDS ({MAP_NAME}) ---

@bot.tree.command(name=CMD, description=f"Post or reset the {MAP_NAME} channel tracker embed.")
async def slash_b2(interaction: discord.Interaction):
    if not is_helper(interaction.user):
        await interaction.response.send_message(f"❌ Only **{HELPER_ROLE_NAME}** or Administrators can post the tracker.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))
        return

    await interaction.response.defer(ephemeral=True)

    old_ch_id = tracker_message_info.get("channel_id")
    old_msg_id = tracker_message_info.get("message_id")
    if old_ch_id and old_msg_id:
        old_channel = bot.get_channel(old_ch_id)
        if old_channel:
            try:
                old_msg = await old_channel.fetch_message(old_msg_id)
                await old_msg.delete()
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                pass

    msg = await interaction.channel.send(embed=build_embed(), view=TrackerView(page=1))
    tracker_message_info["channel_id"] = msg.channel.id
    tracker_message_info["message_id"] = msg.id
    global current_page
    current_page = 1
    await save_data()
    await interaction.followup.send(f"✅ {MAP_NAME} Tracker posted successfully!", ephemeral=True)
    asyncio.create_task(auto_delete_interaction(interaction))
    await send_audit_log(f"📋 [Staff] <@{interaction.user.id}> posted/reset the {MAP_NAME} tracker board in <#{msg.channel.id}>.")


@bot.tree.command(name=f"{CMD}add", description=f"Manually assign a {MAP_NAME} channel to a member.")
@app_commands.describe(channel="Channel number (1-40)", member="The member to assign", minutes="Duration in minutes (optional)")
async def slash_b2add(interaction: discord.Interaction, channel: int, member: discord.Member, minutes: int = DEFAULT_MINUTES):
    if not is_helper(interaction.user):
        await interaction.response.send_message(f"❌ Only **{HELPER_ROLE_NAME}** can use this command.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))
        return

    if channel < 1 or channel > TOTAL_CHANNELS or minutes < 1:
        await interaction.response.send_message("❌ Invalid channel number or minutes.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))
        return

    await interaction.response.defer(ephemeral=True)

    now = int(time.time())
    async with data_lock:
        for c, info in list(channel_data.items()):
            if info.get("type") == "member" and info["user_id"] == member.id:
                del channel_data[c]

        channel_data[channel] = {
            "type": "member",
            "user_id": member.id,
            "end_time": now + (minutes * 60),
            "queue": [],
        }

    await interaction.followup.send(f"🛡️ Manually assigned **Ch {channel}** to {member.mention} for **{minutes}m**.", ephemeral=True)
    asyncio.create_task(auto_delete_interaction(interaction))
    await send_audit_log(f"🛡️ [Staff] <@{interaction.user.id}> manually assigned **Ch {channel}** to {member.mention} for **{minutes}m** via `/{CMD}add`.")
    await update_tracker_message()


@bot.tree.command(name=f"{CMD}clear", description=f"Clear a specific {MAP_NAME} channel.")
@app_commands.describe(channel="Channel number (1-40)")
async def slash_b2clear(interaction: discord.Interaction, channel: int):
    if not is_helper(interaction.user):
        await interaction.response.send_message(f"❌ Only **{HELPER_ROLE_NAME}** can use this command.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))
        return

    await interaction.response.defer(ephemeral=True)

    async with data_lock:
        existed = channel in channel_data
        if existed:
            del channel_data[channel]

    if existed:
        await interaction.followup.send(f"🛡️ Cleared **Ch {channel}**.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))
        await send_audit_log(f"🛡️ [Staff] <@{interaction.user.id}> cleared **Ch {channel}** via `/{CMD}clear`.")
        await update_tracker_message()
    else:
        await interaction.followup.send(f"ℹ️ **Ch {channel}** is already unknown.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))


@bot.tree.command(name=f"{CMD}clearall", description=f"Reset all {MAP_NAME} channels to unknown.")
async def slash_b2clearall(interaction: discord.Interaction):
    if not is_helper(interaction.user):
        await interaction.response.send_message(f"❌ Only **{HELPER_ROLE_NAME}** can use this command.", ephemeral=True)
        asyncio.create_task(auto_delete_interaction(interaction))
        return

    await interaction.response.defer(ephemeral=True)

    async with data_lock:
        channel_data.clear()

    await interaction.followup.send(f"🛡️ All {MAP_NAME} channels reset to unknown.", ephemeral=True)
    asyncio.create_task(auto_delete_interaction(interaction))
    await send_audit_log(f"🛡️ [Staff] <@{interaction.user.id}> reset all {MAP_NAME} channels to unknown via `/{CMD}clearall`.")
    await update_tracker_message()


# --- LEGACY TEXT COMMANDS (! PREFIX) ---

@bot.command(name=f"start{CMD}")
async def setup_b2_text(ctx):
    if not is_helper(ctx.author):
        try:
            await ctx.message.delete()
            await ctx.send(f"❌ Only **{HELPER_ROLE_NAME}** or Administrators can post the tracker.", delete_after=5)
        except discord.HTTPException:
            pass
        return

    try:
        await ctx.message.delete()
    except discord.HTTPException:
        pass

    old_ch_id = tracker_message_info.get("channel_id")
    old_msg_id = tracker_message_info.get("message_id")
    if old_ch_id and old_msg_id:
        old_channel = bot.get_channel(old_ch_id)
        if old_channel:
            try:
                old_msg = await old_channel.fetch_message(old_msg_id)
                await old_msg.delete()
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                pass

    msg = await ctx.send(embed=build_embed(), view=TrackerView(page=1))
    tracker_message_info["channel_id"] = msg.channel.id
    tracker_message_info["message_id"] = msg.id
    global current_page
    current_page = 1
    await save_data()
    await send_audit_log(f"📋 [Staff] <@{ctx.author.id}> posted/reset the {MAP_NAME} tracker board in <#{msg.channel.id}> via `!start{CMD}`.")


@bot.command(name=f"{CMD}clear")
async def clear_b2_ch(ctx, ch: int):
    if not is_helper(ctx.author):
        return
    try:
        await ctx.message.delete()
    except discord.HTTPException:
        pass
    async with data_lock:
        existed = ch in channel_data
        if existed:
            del channel_data[ch]
    if existed:
        await send_audit_log(f"🛡️ [Staff] <@{ctx.author.id}> cleared **Ch {ch}** via `!{CMD}clear`.")
        await update_tracker_message()
        await ctx.send(f"🛡️ Cleared **Ch {ch}**.", delete_after=5)
    else:
        await ctx.send(f"ℹ️ **Ch {ch}** is already unknown.", delete_after=5)


@bot.command(name=f"{CMD}clearall")
async def clear_all_b2(ctx):
    if not is_helper(ctx.author):
        return
    try:
        await ctx.message.delete()
    except discord.HTTPException:
        pass
    async with data_lock:
        channel_data.clear()
    await send_audit_log(f"🛡️ [Staff] <@{ctx.author.id}> reset all {MAP_NAME} channels to unknown via `!{CMD}clearall`.")
    await update_tracker_message()
    await ctx.send(f"🛡️ All {MAP_NAME} channels reset to unknown.", delete_after=5)


@bot.command(name=f"{CMD}add")
async def add_b2_member(ctx, ch: int, minutes: int, member: discord.Member):
    if not is_helper(ctx.author):
        try:
            await ctx.message.delete()
            await ctx.send(f"❌ Only **{HELPER_ROLE_NAME}** can use this command.", delete_after=5)
        except discord.HTTPException:
            pass
        return

    try:
        await ctx.message.delete()
    except discord.HTTPException:
        pass

    if ch < 1 or ch > TOTAL_CHANNELS or minutes < 1:
        try:
            await ctx.send("❌ Invalid channel number or minutes.", delete_after=5)
        except discord.HTTPException:
            pass
        return

    now = int(time.time())
    async with data_lock:
        for c, info in list(channel_data.items()):
            if info.get("type") == "member" and info["user_id"] == member.id:
                del channel_data[c]

        channel_data[ch] = {
            "type": "member",
            "user_id": member.id,
            "end_time": now + (minutes * 60),
            "queue": [],
        }

    await send_audit_log(f"🛡️ [Staff] <@{ctx.author.id}> manually assigned **Ch {ch}** to {member.mention} for **{minutes}m** via `!{CMD}add`.")
    await update_tracker_message()
    try:
        await ctx.send(f"🛡️ Manually assigned **Ch {ch}** to {member.mention} for **{minutes}m**.", delete_after=5)
    except discord.HTTPException:
        pass


if __name__ == "__main__":
    keep_alive()
    bot.run(BOT_TOKEN)
