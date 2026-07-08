"""
╔══════════════════════════════════════════════════════════════════════════════╗
║                     Discord Payment Bot                                     ║
║                     Components V2  |  Single File Edition                   ║
║                     discord.py 2.4+  |  aiohttp  |  aiosqlite              ║
╠══════════════════════════════════════════════════════════════════════════════╣
║  Install  :  pip install discord.py aiohttp aiosqlite                       ║
║  Run      :  python bot.py                                                   ║
╠══════════════════════════════════════════════════════════════════════════════╣
║  /payment setup        — Configure VietQR + Casso                           ║
║  /payment create       — Generate a QR payment request                      ║
║  /payment check        — Check payment status by ref                        ║
║  /payment confirm      — Manually confirm a payment                         ║
║  /payment cancel       — Cancel a pending payment                           ║
║  /payment list         — List all payments with filter                      ║
║  /payment announce_all — Send daily summary to channel                      ║
║  /payment info         — Show current payment config                        ║
╠══════════════════════════════════════════════════════════════════════════════╣
║  /ping             — Check bot latency                                      ║
╚══════════════════════════════════════════════════════════════════════════════╝
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import pathlib
import random
import string
import time
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import aiosqlite
import discord
from discord import app_commands
from discord.ext import commands, tasks


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                              CREDENTIALS                                    ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

TOKEN    = os.getenv("TOKEN", "")
OWNER_ID = 1512303397120901191  # Discord User ID của chủ bot
PREFIX   = "!"


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                               LOGGING                                       ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("Bot")


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                             OWNER CHECK                                     ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

def is_owner():
    async def predicate(interaction: discord.Interaction) -> bool:
        if interaction.user.id != OWNER_ID:
            await interaction.response.send_message(
                "Access Denied. This Command Is Restricted To The Bot Owner.",
                ephemeral=True,
            )
            return False
        return True
    return app_commands.check(predicate)


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                        COMPONENTS V2 HELPERS                                ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

V2_FLAG = 1 << 15

def _text(content: str) -> dict:
    return {"type": 10, "content": content}

def _separator(divider: bool = True, spacing: int = 1) -> dict:
    return {"type": 14, "divider": divider, "spacing": spacing}

def _button(label: str, custom_id: str, style: int = 2) -> dict:
    return {"type": 2, "style": style, "label": label, "custom_id": custom_id}

def _action_row(*buttons) -> dict:
    return {"type": 1, "components": list(buttons)}

def _container(*components, accent_color: int = 0x3498DB) -> dict:
    return {"type": 17, "accent_color": accent_color, "components": list(components)}

def _section(text_content: str, thumbnail_url: str) -> dict:
    return {
        "type": 9,
        "components": [{"type": 10, "content": text_content}],
        "accessory":  {"type": 11, "media": {"url": thumbnail_url}},
    }

async def _v2_send(channel: discord.TextChannel, components: list[dict]) -> dict:
    url     = f"https://discord.com/api/v10/channels/{channel.id}/messages"
    headers = {"Authorization": f"Bot {TOKEN}", "Content-Type": "application/json"}
    payload = {"flags": V2_FLAG, "components": components}
    async with aiohttp.ClientSession() as s:
        async with s.post(url, json=payload, headers=headers) as r:
            data = await r.json()
            if r.status not in (200, 201):
                log.error("V2 Send Error %s: %s", r.status, data)
            return data

async def _v2_followup(
    interaction: discord.Interaction,
    components: list[dict],
    *,
    ephemeral: bool = True,
) -> None:
    flags   = V2_FLAG | (64 if ephemeral else 0)
    url     = f"https://discord.com/api/v10/webhooks/{interaction.application_id}/{interaction.token}"
    headers = {"Authorization": f"Bot {TOKEN}", "Content-Type": "application/json"}
    payload = {"flags": flags, "components": components}
    async with aiohttp.ClientSession() as s:
        async with s.post(url, json=payload, headers=headers) as r:
            if r.status not in (200, 201):
                log.error("V2 Followup Error %s: %s", r.status, await r.json())

async def _v2_edit_msg(channel_id: int, message_id: int, components: list[dict]) -> None:
    url     = f"https://discord.com/api/v10/channels/{channel_id}/messages/{message_id}"
    headers = {"Authorization": f"Bot {TOKEN}", "Content-Type": "application/json"}
    payload = {"flags": V2_FLAG, "components": components}
    async with aiohttp.ClientSession() as s:
        async with s.patch(url, json=payload, headers=headers) as r:
            if r.status not in (200, 201):
                log.error("V2 Edit Error %s: %s", r.status, await r.json())


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                      PERSISTENT STORE  (SQLite via aiosqlite)               ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

DB_PATH = pathlib.Path("bot.db")

# In-memory config + runtime data (payments) — still kept per-guild
_STORE: dict[int, dict] = {}

_DEFAULTS: dict = {
    "pay_bank_id":      "ICB",
    "pay_account_no":   "0907617630",
    "pay_account_name": "Nguyen Van A",
    "pay_casso_key":    None,
    "pay_log_channel":  None,
    "pay_confirm_role": None,
    "pay_timeout":      600,
    "payments":         {},
    "pay_announce_channel": None,
}

_CONFIG_KEYS = {
    "pay_bank_id", "pay_account_no", "pay_account_name",
    "pay_casso_key", "pay_log_channel", "pay_confirm_role", "pay_timeout",
    "pay_announce_channel",
}

# ── Database init ──────────────────────────────────────────────────────────────

async def _db_init() -> None:
    """Create all tables if they don't exist yet."""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript("""
            -- Guild config (one row per guild)
            CREATE TABLE IF NOT EXISTS guild_config (
                guild_id    INTEGER PRIMARY KEY,
                data_json   TEXT    NOT NULL DEFAULT '{}'
            );

            -- Payment records
            CREATE TABLE IF NOT EXISTS payments (
                ref             TEXT    NOT NULL,
                guild_id        INTEGER NOT NULL,
                user_id         INTEGER NOT NULL,
                amount          INTEGER NOT NULL,
                description     TEXT,
                channel_id      INTEGER,
                message_id      INTEGER,
                status          TEXT    NOT NULL DEFAULT 'pending',
                created_at      REAL    NOT NULL,
                confirmed_at    REAL,
                confirmed_by_tx TEXT,
                PRIMARY KEY (ref, guild_id)
            );
        """)
        await db.commit()
    log.info("Database Initialised At %s", DB_PATH)


# ── Load / Save guild config ───────────────────────────────────────────────────

async def _db_load_all() -> None:
    """Load all guild configs from SQLite into _STORE."""
    global _STORE
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT guild_id, data_json FROM guild_config") as cur:
            rows = await cur.fetchall()
    for guild_id, data_json in rows:
        try:
            saved = json.loads(data_json)
        except Exception:
            saved = {}
        d = dict(_DEFAULTS)
        for k in _CONFIG_KEYS:
            if k in saved:
                d[k] = saved[k]
        d["payments"] = {}  # payments loaded lazily from DB
        _STORE[int(guild_id)] = d
    log.info("Loaded SQLite — %d Guild(s) Restored.", len(_STORE))


async def _db_save_guild(guild_id: int) -> None:
    """Persist one guild's config to SQLite (async-safe)."""
    d = _STORE.get(guild_id)
    if d is None:
        return
    blob = {k: d[k] for k in _CONFIG_KEYS if k in d}
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO guild_config(guild_id, data_json) VALUES(?,?) "
            "ON CONFLICT(guild_id) DO UPDATE SET data_json=excluded.data_json",
            (guild_id, json.dumps(blob, ensure_ascii=False)),
        )
        await db.commit()


def _gdata(guild_id: int) -> dict:
    if guild_id not in _STORE:
        _STORE[guild_id] = dict(_DEFAULTS)
        _STORE[guild_id]["payments"] = {}
    return _STORE[guild_id]


# ── Payment DB helpers ─────────────────────────────────────────────────────────

async def _db_save_payment(guild_id: int, ref: str, p: dict) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO payments(ref,guild_id,user_id,amount,description,channel_id,"
            "message_id,status,created_at,confirmed_at,confirmed_by_tx) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(ref,guild_id) DO UPDATE SET "
            "status=excluded.status, confirmed_at=excluded.confirmed_at, "
            "confirmed_by_tx=excluded.confirmed_by_tx",
            (
                ref, guild_id, p["user_id"], p["amount"], p.get("description",""),
                p["channel_id"], p["message_id"], p["status"],
                p["created_at"], p.get("confirmed_at"), p.get("confirmed_by_tx"),
            ),
        )
        await db.commit()


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                           VIETQR HELPER                                     ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

VIETQR_BANKS = {
    "ACB":         "ACB",
    "BIDV":        "BIDV",
    "MB":          "MB",
    "MSB":         "MSB",
    "OCB":         "OCB",
    "SCB":         "SCB",
    "SHB":         "SHB",
    "TCB":         "TCB",
    "TPB":         "TPB",
    "VCB":         "VCB",
    "VIB":         "VIB",
    "VPB":         "VPB",
    "VIETINBANK":  "ICB",
    "AGRIBANK":    "VBA",
    "TPBANK":      "TPB",
    "SACOMBANK":   "STB",
    "HDBANK":      "HDB",
    "SEABANK":     "SEAB",
    "ABBANK":      "ABB",
    "BAOVIETBANK": "BVB",
}

def _vietqr_url(
    bank_id: str,
    account_no: str,
    account_name: str,
    amount: int,
    ref: str,
) -> str:
    from urllib.parse import quote
    base  = f"https://img.vietqr.io/image/{bank_id}-{account_no}-compact2.png"
    query = (
        f"?amount={amount}"
        f"&addInfo={quote(ref)}"
        f"&accountName={quote(account_name)}"
    )
    return base + query

def _gen_ref(guild_id: int, user_id: int) -> str:
    chars  = string.ascii_uppercase + string.digits
    suffix = "".join(random.choices(chars, k=6))
    return f"PAY{suffix}"


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                         CASSO AUTO-CONFIRM                                  ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

async def _casso_get_transactions(api_key: str, from_id: int = 0) -> list[dict]:
    url     = "https://oauth.casso.vn/v2/transactions"
    headers = {"Authorization": f"Apikey {api_key}"}
    params  = {"page": 1, "pageSize": 20}
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(
                url, headers=headers, params=params,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as r:
                if r.status != 200:
                    log.warning("Casso API Error: %s", r.status)
                    return []
                data = await r.json()
                return data.get("data", {}).get("records", [])
    except Exception as e:
        log.warning("Casso Poll Error: %s", e)
        return []


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                         PAYMENT STORE HELPERS                               ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

async def _payment_create(
    guild_id: int,
    user_id: int,
    amount: int,
    description: str,
    channel_id: int,
    message_id: int,
    ref: str = "",
) -> dict:
    d = _gdata(guild_id)
    if not ref:
        ref = _gen_ref(guild_id, user_id)
        while ref in d["payments"]:
            ref = _gen_ref(guild_id, user_id)
    payment = {
        "ref":             ref,
        "guild_id":        guild_id,
        "user_id":         user_id,
        "amount":          amount,
        "description":     description,
        "channel_id":      channel_id,
        "message_id":      message_id,
        "status":          "pending",
        "created_at":      time.time(),
        "confirmed_at":    None,
        "confirmed_by_tx": None,
    }
    d["payments"][ref] = payment
    await _db_save_payment(guild_id, ref, payment)
    return payment

def _payment_get(guild_id: int, ref: str) -> dict | None:
    return _gdata(guild_id)["payments"].get(ref)

async def _payment_confirm(guild_id: int, ref: str, tx_id: str) -> bool:
    p = _payment_get(guild_id, ref)
    if not p or p["status"] != "pending":
        return False
    p["status"]          = "confirmed"
    p["confirmed_at"]    = time.time()
    p["confirmed_by_tx"] = tx_id
    await _db_save_payment(guild_id, ref, p)
    return True

async def _payment_expire(guild_id: int, ref: str) -> bool:
    p = _payment_get(guild_id, ref)
    if not p or p["status"] != "pending":
        return False
    p["status"] = "expired"
    await _db_save_payment(guild_id, ref, p)
    return True


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                              BOT SETUP                                      ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

intents                 = discord.Intents.default()
intents.message_content = True
intents.members         = True

bot = commands.Bot(command_prefix=PREFIX, intents=intents, help_command=None)


async def _sync_commands():
    try:
        synced = await bot.tree.sync()
        log.info("Slash Commands Synced — %d Commands", len(synced))
    except Exception as e:
        log.error("Sync Error: %s", e)


@bot.event
async def on_ready():
    await _db_init()
    await _db_load_all()
    await bot.change_presence(status=discord.Status.online)
    if not payment_checker.is_running():
        payment_checker.start()
    if not payment_expiry.is_running():
        payment_expiry.start()
    if not daily_summary_task.is_running():
        daily_summary_task.start()
    log.info(
        "Logged In As %s  |  Guilds: %d  |  Owner ID: %d",
        bot.user, len(bot.guilds), OWNER_ID,
    )
    # Sync slash commands in background so interactions aren't blocked
    asyncio.create_task(_sync_commands())


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                       PAYMENT DAILY SUMMARY HELPER                          ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

async def _send_daily_summary(
    guild_id:   int,
    channel_id: int,
    *,
    note:  str | None = None,
    actor: str        = "Auto",
) -> None:
    guild = bot.get_guild(guild_id)
    if not guild:
        return
    channel = guild.get_channel(channel_id)
    if not channel:
        return

    d        = _gdata(guild_id)
    now      = time.time()
    today_ts = now - 86400

    confirmed = [
        (ref, p) for ref, p in d["payments"].items()
        if p["status"] == "confirmed"
        and p.get("confirmed_at", 0) >= today_ts
    ]
    confirmed.sort(key=lambda x: x[1].get("confirmed_at", 0))

    date_str  = datetime.now(timezone.utc).strftime("%d/%m/%Y")
    ts_now    = int(now)
    note_line = f"\n\n**Note:** {note}" if note else ""

    if not confirmed:
        await _v2_send(channel, [  # type: ignore
            _container(
                _text(f"## 💰 Daily Payment Summary — {date_str}"),
                _separator(),
                _text(
                    f"**Total Payments:** 0\n"
                    f"**Total Revenue:** `0 VND`\n\n"
                    f"No Confirmed Payments In The Last 24 Hours."
                    f"{note_line}"
                ),
                _separator(),
                _text(f"-# Auto-Generated At 00:00  —  <t:{ts_now}:F>"),
            )
        ])
        return

    total_vnd = sum(p["amount"] for _, p in confirmed)
    rows      = []
    for ref, p in confirmed:
        payer   = guild.get_member(p["user_id"])
        p_str   = payer.mention if payer else f"<@{p['user_id']}>"
        conf_ts = int(p.get("confirmed_at", p["created_at"]))
        rows.append(f"✅ `{ref}` — **{p['amount']:,} VND** — {p_str} — <t:{conf_ts}:t>")

    await _v2_send(channel, [  # type: ignore
        _container(
            _text(f"## 💰 Daily Payment Summary — {date_str}"),
            _separator(),
            _text(
                f"**Total Payments:** {len(confirmed)}\n"
                f"**Total Revenue:** `{total_vnd:,} VND`"
                f"{note_line}"
            ),
            _separator(),
            _text("\n".join(rows)),
            _separator(),
            _text(f"-# Auto-Generated At 00:00  —  <t:{ts_now}:F>"),
        )
    ])
    log.info(
        "Daily Summary Sent To #%s — %d Payments — %s VND — By %s",
        channel, len(confirmed), total_vnd, actor,
    )


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║               BACKGROUND TASK — PAYMENT AUTO-CONFIRM (15s)                 ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

@tasks.loop(seconds=15)
async def payment_checker():
    for guild_id, gd in list(_STORE.items()):
        casso_key = gd.get("pay_casso_key")
        if not casso_key:
            continue
        pending = {ref: p for ref, p in gd["payments"].items() if p["status"] == "pending"}
        if not pending:
            continue
        txs = await _casso_get_transactions(casso_key)
        for tx in txs:
            desc   = str(tx.get("description", "") or tx.get("memo", "")).upper()
            amount = int(tx.get("amount", 0))
            tx_id  = str(tx.get("id", ""))
            for ref, p in list(pending.items()):
                if p["status"] != "pending":
                    continue
                if ref.upper() in desc and amount >= p["amount"]:
                    if await _payment_confirm(guild_id, ref, tx_id):
                        await _notify_payment_confirmed(guild_id, ref)
                        pending.pop(ref, None)
                        break

@payment_checker.before_loop
async def before_checker():
    await bot.wait_until_ready()


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║               BACKGROUND TASK — PAYMENT EXPIRY CHECK (60s)                 ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

@tasks.loop(seconds=60)
async def payment_expiry():
    now = time.time()
    for guild_id, gd in list(_STORE.items()):
        timeout = gd.get("pay_timeout", 600)
        for ref, p in list(gd["payments"].items()):
            if p["status"] != "pending":
                continue
            if now - p["created_at"] > timeout:
                if await _payment_expire(guild_id, ref):
                    await _notify_payment_expired(guild_id, ref)

@payment_expiry.before_loop
async def before_expiry():
    await bot.wait_until_ready()


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║               BACKGROUND TASK — DAILY SUMMARY (00:00 UTC+7)                ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

@tasks.loop(minutes=1)
async def daily_summary_task():
    now_utc7 = datetime.now(timezone.utc).astimezone(
        __import__("zoneinfo", fromlist=["ZoneInfo"]).ZoneInfo("Asia/Ho_Chi_Minh")
    )
    if now_utc7.hour != 0 or now_utc7.minute != 0:
        return
    for guild_id, gd in list(_STORE.items()):
        ch_id = gd.get("pay_announce_channel")
        if not ch_id:
            continue
        await _send_daily_summary(guild_id, ch_id, actor="Daily Auto-Task")

@daily_summary_task.before_loop
async def before_daily():
    await bot.wait_until_ready()


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                        PAYMENT NOTIFICATIONS                                ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

async def _notify_payment_confirmed(guild_id: int, ref: str):
    d = _gdata(guild_id)
    p = d["payments"].get(ref)
    if not p:
        return
    guild  = bot.get_guild(guild_id)
    if not guild:
        return
    member = guild.get_member(p["user_id"])
    ts     = int(time.time())

    try:
        await _v2_edit_msg(p["channel_id"], p["message_id"], [
            _container(
                _text("## ✅ Payment Confirmed"),
                _separator(),
                _text(
                    f"**Reference:** `{ref}`\n"
                    f"**Amount:** `{p['amount']:,} VND`\n"
                    f"**Status:** ✅ Confirmed\n"
                    f"**Payer:** {member.mention if member else '<@' + str(p['user_id']) + '>'}\n"
                    f"-# Confirmed <t:{ts}:R>"
                ),
            )
        ])
    except Exception as e:
        log.warning("Could Not Edit Payment Message: %s", e)

    log_ch_id = d.get("pay_log_channel")
    if log_ch_id:
        log_ch = guild.get_channel(log_ch_id)
        if log_ch:
            ping_role = d.get("pay_confirm_role")
            ping_txt  = f"<@&{ping_role}> " if ping_role else ""
            await _v2_send(log_ch, [  # type: ignore
                _container(
                    _text("## ✅ Payment Received"),
                    _separator(),
                    _section(
                        f"**Reference:** `{ref}`\n"
                        f"**Amount:** `{p['amount']:,} VND`\n"
                        f"**Payer:** {member.mention if member else 'ID: ' + str(p['user_id'])}\n"
                        f"**TX ID:** `{p.get('confirmed_by_tx', 'N/A')}`",
                        member.display_avatar.with_size(256).url if member
                        else "https://cdn.discordapp.com/embed/avatars/0.png",
                    ),
                    _separator(),
                    _text(f"{ping_txt}-# <t:{ts}:F>"),
                )
            ])

    log.info("Payment %s Confirmed For User %s — %s VND", ref, p["user_id"], p["amount"])


async def _notify_payment_expired(guild_id: int, ref: str):
    d = _gdata(guild_id)
    p = d["payments"].get(ref)
    if not p:
        return

    try:
        await _v2_edit_msg(p["channel_id"], p["message_id"], [
            _container(
                _text("## ⏰ Payment Expired"),
                _separator(),
                _text(
                    f"**Reference:** `{ref}`\n"
                    f"**Amount:** `{p['amount']:,} VND`\n"
                    f"**Status:** ⏰ Expired — No Payment Received\n"
                    f"-# This Message Will Be Deleted In 5 Seconds."
                ),
            )
        ])
    except Exception as e:
        log.warning("Could Not Edit Expired Payment Message: %s", e)

    await asyncio.sleep(5)
    try:
        url     = f"https://discord.com/api/v10/channels/{p['channel_id']}/messages/{p['message_id']}"
        headers = {"Authorization": f"Bot {TOKEN}"}
        async with aiohttp.ClientSession() as s:
            async with s.delete(url, headers=headers) as r:
                if r.status not in (200, 204):
                    log.warning("Could Not Delete Expired Payment Message: %s", r.status)
    except Exception as e:
        log.warning("Could Not Delete Expired Payment Message: %s", e)

    log.info("Payment %s Expired And Message Deleted", ref)


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                          /payment COMMANDS                                  ║
# ╠══════════════════════════════════════════════════════════════════════════════╣
# ║  /payment setup        — Configure VietQR + Casso                           ║
# ║  /payment create       — Generate a QR payment request                      ║
# ║  /payment check        — Check payment status by ref                        ║
# ║  /payment confirm      — Manually confirm a payment (owner)                 ║
# ║  /payment cancel       — Cancel a pending payment (owner)                   ║
# ║  /payment list         — List all payments with filter                      ║
# ║  /payment announce_all — Send daily summary to channel                      ║
# ║  /payment info         — Show current payment config                        ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

payment_grp = app_commands.Group(
    name="payment",
    description="VietQR Payment System",
    default_permissions=discord.Permissions(0),
)


@payment_grp.command(name="setup", description="Configure The VietQR AutoBank Payment System")
@app_commands.describe(
    bank_id="VietQR Bank Code (E.g. MB, VCB, TCB, VPB, TPB, ACB)",
    account_no="Bank Account Number",
    account_name="Account Holder Name (Shown On QR)",
    casso_key="Casso API Key For Auto-Confirm (Get From casso.vn)",
    log_channel="Channel To Log Confirmed Payments",
    confirm_role="Role To Ping On Payment Confirmed (Optional)",
    timeout="Payment Expiry In Minutes (Default: 10)",
)
@is_owner()
async def payment_setup(
    interaction:   discord.Interaction,
    bank_id:       str,
    account_no:    str,
    account_name:  str,
    casso_key:     str,
    log_channel:   discord.TextChannel,
    confirm_role:  Optional[discord.Role] = None,
    timeout:       int = 10,
):
    await interaction.response.defer(ephemeral=True)
    d             = _gdata(interaction.guild_id)
    bank_id_upper = bank_id.strip().upper()

    d["pay_bank_id"]      = bank_id_upper
    d["pay_account_no"]   = account_no.strip()
    d["pay_account_name"] = account_name.strip()
    d["pay_casso_key"]    = casso_key.strip()
    d["pay_log_channel"]  = log_channel.id
    d["pay_confirm_role"] = confirm_role.id if confirm_role else None
    d["pay_timeout"]      = max(1, timeout) * 60
    await _db_save_guild(interaction.guild_id)

    await _v2_followup(interaction, [
        _container(
            _text("## ✅ Payment System Configured"),
            _separator(),
            _text(
                f"**Bank:** `{bank_id_upper}`\n"
                f"**Account No:** `{account_no}`\n"
                f"**Account Name:** `{account_name}`\n"
                f"**Log Channel:** {log_channel.mention}\n"
                f"**Ping Role:** {confirm_role.mention if confirm_role else '`None`'}\n"
                f"**Casso API Key:** `{'*' * min(len(casso_key), 8)}...` *(Hidden)*\n"
                f"**Payment Timeout:** `{timeout} Minutes`\n\n"
                "Auto-Confirm: Bot Will Poll Casso Every 15s And Confirm Matching Payments.\n"
                "Run `/payment create` To Generate A QR Code."
            ),
        )
    ])
    log.info(
        "Payment Setup By %s In '%s' — Bank: %s  Account: %s",
        interaction.user, interaction.guild.name, bank_id_upper, account_no,
    )


@payment_grp.command(name="create", description="Generate A VietQR Payment QR Code")
@app_commands.describe(
    amount="Amount In VND (E.g. 50000)",
    user="Who Is Paying (Optional, Defaults To You)",
)
@is_owner()
async def payment_create(
    interaction: discord.Interaction,
    amount:      int,
    user:        Optional[discord.Member] = None,
):
    await interaction.response.defer(ephemeral=False, thinking=True)
    d = _gdata(interaction.guild_id)

    if not d.get("pay_bank_id") or not d.get("pay_account_no"):
        return await interaction.followup.send(
            "Payment System Not Configured. Ask An Admin To Run `/payment setup` First.",
            ephemeral=True,
        )

    if amount < 1000:
        return await interaction.followup.send(
            "Minimum Amount Is `1,000 VND`.", ephemeral=True
        )

    payer      = user or interaction.user
    bank_id    = d["pay_bank_id"]
    account_no = d["pay_account_no"]
    acc_name   = d["pay_account_name"]
    ref        = _gen_ref(interaction.guild_id, payer.id)
    while ref in d["payments"]:
        ref = _gen_ref(interaction.guild_id, payer.id)

    qr_url = _vietqr_url(bank_id, account_no, acc_name, amount, ref)
    ts     = int(time.time())
    expire = ts + d.get("pay_timeout", 600)

    channel: discord.TextChannel = interaction.channel  # type: ignore
    msg_data = await _v2_send(channel, [
        _container(
            _text("## 🏦 Payment Request"),
            _separator(),
            _section(
                f"**Payer:** {payer.mention}\n"
                f"**Amount:** `{amount:,} VND`\n"
                f"**Bank:** `{bank_id}` — `{account_no}`\n"
                f"**Account Name:** `{acc_name}`\n"
                f"**Transfer Description:** `{ref}`\n"
                f"⏰ Expires <t:{expire}:R>",
                qr_url,
            ),
            _separator(),
            _text(
                "**Instructions:**\n"
                "> 1️⃣  Open Your Banking App\n"
                "> 2️⃣  Scan The QR Code On The Right\n"
                f"> 3️⃣  Enter Exactly This Transfer Description: **`{ref}`** — Required!\n"
                "> 4️⃣  Bot Will Auto-Confirm Within A Few Seconds\n\n"
                "-# Do Not Change The Transfer Description Or Payment Will Not Be Detected."
            ),
            _separator(),
            _action_row(_button("❌ Cancel Payment", f"payment:cancel:{ref}", style=4)),
        )
    ])

    msg_id = int(msg_data.get("id", 0))
    await _payment_create(interaction.guild_id, payer.id, amount, "", channel.id, msg_id, ref=ref)

    try:
        await interaction.delete_original_response()
    except Exception:
        pass

    log.info(
        "Payment %s Created — %s VND — Payer: %s — Bank: %s %s",
        ref, amount, payer, bank_id, account_no,
    )


@payment_grp.command(name="check", description="Manually Check A Payment Status By Reference Code")
@app_commands.describe(ref="Payment Reference Code (E.g. PAYAB1234)")
@is_owner()
async def payment_check(interaction: discord.Interaction, ref: str):
    await interaction.response.defer(ephemeral=True)
    d = _gdata(interaction.guild_id)
    p = d["payments"].get(ref.upper())
    if not p:
        return await interaction.response.send_message(
            f"Payment `{ref}` Not Found.", ephemeral=True
        )

    status_icon = {
        "pending":   "⏳",
        "confirmed": "✅",
        "expired":   "⏰",
        "cancelled": "❌",
    }.get(p["status"], "❓")
    payer = interaction.guild.get_member(p["user_id"])
    ts    = int(p["created_at"])

    await _v2_followup(interaction, [
        _container(
            _text(f"## {status_icon} Payment Status"),
            _separator(),
            _text(
                f"**Reference:** `{ref}`\n"
                f"**Status:** {status_icon} {p['status'].upper()}\n"
                f"**Amount:** `{p['amount']:,} VND`\n"
                f"**Payer:** {payer.mention if payer else 'ID: ' + str(p['user_id'])}\n"
                f"**Created:** <t:{ts}:F>\n"
                + (f"**TX ID:** `{p['confirmed_by_tx']}`" if p.get("confirmed_by_tx") else "")
            ),
        )
    ])


@payment_grp.command(name="confirm", description="Manually Confirm A Payment (Owner Only)")
@app_commands.describe(ref="Payment Reference Code To Confirm")
@is_owner()
async def payment_confirm(interaction: discord.Interaction, ref: str):
    d          = _gdata(interaction.guild_id)
    ref_up     = ref.strip().upper()
    payments   = d["payments"]

    matched_key = next((k for k in payments if k.upper() == ref_up), None)
    if not matched_key:
        pending_refs = [k for k, v in payments.items() if v["status"] == "pending"]
        hint = (
            "\n\n**Active Payments:** " + ", ".join(f"`{r}`" for r in pending_refs[:10])
            if pending_refs else ""
        )
        return await interaction.response.send_message(
            f"Payment `{ref_up}` Not Found.{hint}", ephemeral=True
        )

    p = payments[matched_key]
    if p["status"] != "pending":
        return await interaction.response.send_message(
            f"Payment `{matched_key}` Is Already **{p['status'].upper()}**.", ephemeral=True
        )

    await _payment_confirm(interaction.guild_id, matched_key, "MANUAL")
    await _notify_payment_confirmed(interaction.guild_id, matched_key)
    await interaction.response.send_message(
        f"Payment `{matched_key}` Confirmed Manually. ✅", ephemeral=True
    )


@payment_grp.command(name="cancel", description="Cancel A Pending Payment (Owner Only)")
@app_commands.describe(ref="Payment Reference Code To Cancel")
@is_owner()
async def payment_cancel(interaction: discord.Interaction, ref: str):
    d = _gdata(interaction.guild_id)
    p = d["payments"].get(ref.upper())
    if not p:
        return await interaction.response.send_message(
            f"Payment `{ref}` Not Found.", ephemeral=True
        )
    if p["status"] != "pending":
        return await interaction.response.send_message(
            f"Payment Is Already **{p['status'].upper()}**.", ephemeral=True
        )
    await _payment_expire(interaction.guild_id, ref.upper())
    await _notify_payment_expired(interaction.guild_id, ref.upper())
    await interaction.response.send_message(f"Payment `{ref}` Cancelled.", ephemeral=True)


@payment_grp.command(name="list", description="List All Payments (Owner Only)")
@app_commands.describe(status="Filter By Status")
@app_commands.choices(status=[
    app_commands.Choice(name="All",       value="all"),
    app_commands.Choice(name="Pending",   value="pending"),
    app_commands.Choice(name="Confirmed", value="confirmed"),
    app_commands.Choice(name="Expired",   value="expired"),
    app_commands.Choice(name="Cancelled", value="cancelled"),
])
@is_owner()
async def payment_list(interaction: discord.Interaction, status: str = "all"):
    await interaction.response.defer(ephemeral=True)
    d        = _gdata(interaction.guild_id)
    payments = d["payments"]

    filtered = {
        ref: p for ref, p in payments.items()
        if status == "all" or p["status"] == status
    }

    if not filtered:
        return await interaction.response.send_message(
            f"No Payments Found With Status: `{status}`.", ephemeral=True
        )

    icon_map = {"pending": "⏳", "confirmed": "✅", "expired": "⏰", "cancelled": "❌"}
    rows     = []
    for ref, p in list(filtered.items())[-20:]:
        icon   = icon_map.get(p["status"], "❓")
        payer  = interaction.guild.get_member(p["user_id"])
        p_name = payer.display_name if payer else f"ID:{p['user_id']}"
        rows.append(f"{icon} `{ref}` — `{p['amount']:,}₫` — {p_name} — **{p['status']}**")

    total     = len(filtered)
    confirmed = sum(1 for p in filtered.values() if p["status"] == "confirmed")
    total_vnd = sum(p["amount"] for p in filtered.values() if p["status"] == "confirmed")

    await _v2_followup(interaction, [
        _container(
            _text(f"## 💳 Payment List — `{status.upper()}`"),
            _separator(),
            _text(
                f"**Total:** {total}  •  **Confirmed:** {confirmed}  •  **Revenue:** `{total_vnd:,} VND`\n\n"
                + "\n".join(rows)
            ),
        )
    ])


@payment_grp.command(
    name="announce_all",
    description="Manually Send Daily Payment Summary To A Channel",
)
@app_commands.describe(
    channel="Channel To Send The Summary (Also Saves As Auto-Announce Channel)",
    note="Extra Note To Include (Optional)",
)
@is_owner()
async def payment_announce_all(
    interaction: discord.Interaction,
    channel:     discord.TextChannel,
    note:        Optional[str] = None,
):
    await interaction.response.defer(ephemeral=True, thinking=True)
    d = _gdata(interaction.guild_id)
    d["pay_announce_channel"] = channel.id
    await _db_save_guild(interaction.guild_id)

    await _send_daily_summary(
        interaction.guild_id, channel.id, note=note, actor=str(interaction.user)
    )
    await interaction.followup.send(
        f"Summary Sent To {channel.mention}.\n"
        "-# This Channel Is Now Set As The Daily 00:00 Auto-Announce Channel.",
        ephemeral=True,
    )


@payment_grp.command(name="info", description="Show Current Payment System Configuration")
@is_owner()
async def payment_info(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    d = _gdata(interaction.guild_id)
    if not d.get("pay_bank_id"):
        return await interaction.response.send_message(
            "Payment System Not Configured. Run `/payment setup` First.", ephemeral=True
        )

    log_ch    = interaction.guild.get_channel(d.get("pay_log_channel") or 0)
    conf_role = interaction.guild.get_role(d.get("pay_confirm_role") or 0)
    timeout_m = d.get("pay_timeout", 600) // 60
    pending   = sum(1 for p in d["payments"].values() if p["status"] == "pending")
    confirmed = sum(1 for p in d["payments"].values() if p["status"] == "confirmed")
    revenue   = sum(p["amount"] for p in d["payments"].values() if p["status"] == "confirmed")

    await _v2_followup(interaction, [
        _container(
            _text("## 🏦 Payment System Info"),
            _separator(),
            _text(
                f"**Bank:** `{d['pay_bank_id']}`\n"
                f"**Account No:** `{d['pay_account_no']}`\n"
                f"**Account Name:** `{d['pay_account_name']}`\n"
                f"**Log Channel:** {log_ch.mention if log_ch else '`Not Set`'}\n"
                f"**Ping Role:** {conf_role.mention if conf_role else '`None`'}\n"
                f"**Timeout:** `{timeout_m} Minutes`\n"
                f"**Casso Key:** `{'Configured ✅' if d.get('pay_casso_key') else 'Not Set ❌'}`"
            ),
            _separator(),
            _text(
                f"**Stats:**\n"
                f"> Pending: `{pending}`\n"
                f"> Confirmed: `{confirmed}`\n"
                f"> Total Revenue: `{revenue:,} VND`"
            ),
        )
    ])


bot.tree.add_command(payment_grp)


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║               COMPONENT INTERACTION — PAYMENT CANCEL BUTTON                ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

@bot.event
async def on_interaction(interaction: discord.Interaction):
    if interaction.type != discord.InteractionType.component:
        return

    custom_id = (interaction.data or {}).get("custom_id", "")
    if not custom_id.startswith("payment:cancel:"):
        return

    ref      = custom_id[len("payment:cancel:"):].upper()
    guild_id = interaction.guild_id
    if not guild_id:
        return await interaction.response.send_message("Guild Not Found.", ephemeral=True)

    p = _payment_get(guild_id, ref)
    if not p:
        return await interaction.response.send_message(
            f"Payment `{ref}` Not Found.", ephemeral=True
        )
    if p["status"] != "pending":
        return await interaction.response.send_message(
            f"Payment Is Already **{p['status'].upper()}**.", ephemeral=True
        )
    if p["user_id"] != interaction.user.id and interaction.user.id != OWNER_ID:
        return await interaction.response.send_message(
            "Only The Payment Owner Can Cancel This.", ephemeral=True
        )

    await _payment_expire(guild_id, ref)
    await interaction.response.defer()

    await _v2_edit_msg(p["channel_id"], p["message_id"], [
        _container(
            _text("## ❌ Payment Cancelled"),
            _separator(),
            _text(
                f"**Reference:** `{ref}`\n"
                f"**Amount:** `{p['amount']:,} VND`\n"
                f"**Status:** ❌ Cancelled\n"
                f"-# Cancelled By {interaction.user.mention}  —  This Message Will Be Deleted In 5 Seconds."
            ),
        )
    ])
    await asyncio.sleep(5)
    try:
        url     = f"https://discord.com/api/v10/channels/{p['channel_id']}/messages/{p['message_id']}"
        headers = {"Authorization": f"Bot {TOKEN}"}
        async with aiohttp.ClientSession() as s:
            async with s.delete(url, headers=headers) as r:
                if r.status not in (200, 204):
                    log.warning("Could Not Delete Cancelled Payment Message: %s", r.status)
    except Exception as e:
        log.warning("Could Not Delete Cancelled Payment Message: %s", e)

    log.info("Payment %s Cancelled By %s", ref, interaction.user)


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                            ERROR HANDLER                                    ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

@bot.tree.error
async def on_app_command_error(
    interaction: discord.Interaction,
    error: app_commands.AppCommandError,
):
    if isinstance(error, app_commands.MissingPermissions):
        msg = "You Do Not Have Permission To Use This Command."
    elif isinstance(error, app_commands.CheckFailure):
        msg = "Access Denied. You Are Not Authorized To Use This Command."
    else:
        msg = "An Error Occurred. Please Try Again."
    try:
        if interaction.response.is_done():
            await interaction.followup.send(msg, ephemeral=True)
        else:
            await interaction.response.send_message(msg, ephemeral=True)
    except Exception:
        pass


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                          PREFIX COMMANDS                                    ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

@bot.command(name="sync")
async def cmd_sync(ctx: commands.Context):
    if ctx.author.id != OWNER_ID:
        return await ctx.reply("Access Denied. Only The Bot Owner Can Use This Command.")
    msg    = await ctx.reply("Syncing Commands...")
    synced = await bot.tree.sync()
    await msg.edit(content=f"Synced **{len(synced)}** Slash Commands Successfully.")
    log.info("!sync Called By %s — %d Commands Synced", ctx.author, len(synced))


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                            SLASH COMMANDS                                   ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

@bot.tree.command(name="ping", description="Check Bot Latency")
@app_commands.default_permissions()
@is_owner()
async def slash_ping(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=False)
    latency_ms = round(bot.latency * 1000)
    ts = int(datetime.now(timezone.utc).timestamp())
    await _v2_followup(interaction, [
        _container(
            _text("## 🏓 Pong!"),
            _separator(),
            _text(f"**Latency:** `{latency_ms}ms`"),
            _separator(),
            _text(f"-# <t:{ts}:F>"),
        )
    ], ephemeral=False)


# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║                             ENTRY POINT                                     ║
# ╚══════════════════════════════════════════════════════════════════════════════╝

if __name__ == "__main__":
    log.info("Starting Bot  |  Owner ID: %d", OWNER_ID)
    bot.run(TOKEN, log_handler=None)
