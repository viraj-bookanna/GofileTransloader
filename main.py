import hashlib
import json
import logging
import os
import time
import urllib.parse
import uuid
from http import HTTPStatus

import aiohttp
from dotenv import load_dotenv
from pymongo.mongo_client import MongoClient
from pymongo.server_api import ServerApi
from telethon import Button, TelegramClient, events
from telethon.tl.types import MessageEntityUrl

from FastTelethon import download_file

load_dotenv(override=True)
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO
)
DOWNLOAD_TIMEOUT_MINUTES = int(os.getenv("DOWNLOAD_TIMEOUT_MINUTES", "10"))
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36 Edg/146.0.0.0"
PROXY_BASE = "https://wprox.hukers.workers.dev"


def humanify(byte_size):
    siz_list = ["KB", "MB", "GB"]
    for i in range(len(siz_list)):
        if byte_size / 1024 ** (i + 1) < 1024:
            return "{} {}".format(round(byte_size / 1024 ** (i + 1), 2), siz_list[i])


def progress_bar(percentage, progressbar_length=10):
    prefix_char = "█"
    suffix_char = "▒"
    fill = round(progressbar_length * percentage / 100)
    prefix = fill * prefix_char
    suffix = (progressbar_length - fill) * suffix_char
    return f"{prefix}{suffix} {percentage:.2f}%"


class TimeKeeper:
    def __init__(self, title=""):
        self.title = title
        self.last_percentage = 0
        self.last_edited_time = 0


async def prog_callback(desc, current, total, event, file_name, tk):
    percentage = current / total * 100
    if tk.last_percentage + 2 < percentage and tk.last_edited_time + 5 < time.time():
        await event.edit(
            f"{tk.title}\n**{desc}ing**: {progress_bar(percentage)}\n**File Name**: {file_name}\n**Size**: {humanify(total)}\n**{desc}ed**: {humanify(current)}"
        )
        tk.last_percentage = percentage
        tk.last_edited_time = time.time()


def parse_header(header):
    header = header.split(";", 1)
    if len(header) == 1:
        return header[0].strip(), {}
    params = [p.split("=") for p in header[1].split(";")]
    return header[0].strip(), {key[0].strip(): key[1].strip('" ') for key in params}


async def callback_pipe(source_stream, total, progress_callback):
    downloaded = 0
    async for chunk in source_stream:
        yield chunk
        downloaded += len(chunk)
        if progress_callback and total:
            await progress_callback(downloaded, total)


# --- Gofile Upload ---


async def gofile_upload(session, user, data_stream, file_size, file_name, message):
    boundary = uuid.uuid4().hex

    header_part = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{file_name}"\r\n'
        f"Content-Type: application/octet-stream\r\n"
        f"\r\n"
    ).encode()
    footer_part = f"\r\n--{boundary}--\r\n".encode()

    async def multipart_body():
        yield header_part
        async for chunk in data_stream:
            yield chunk
        yield footer_part

    headers = {
        "Content-Type": f"multipart/form-data; boundary={boundary}",
        "Authorization": f"Bearer {user['gofile_token']}",
    }
    if file_size:
        headers["Content-Length"] = str(len(header_part) + file_size + len(footer_part))

    async with session.post(
        "https://upload.gofile.io/uploadfile",
        data=multipart_body(),
        headers=headers,
    ) as resp:
        result = await resp.json()
        if result.get("status") != "ok":
            raise Exception(f"Gofile: {result.get('status', 'unknown error')}")
        return result["data"]


# --- Direct Link Generation ---


def generate_wt(token):
    secret = "g4f8fd9f12h14g"
    raw = f"{USER_AGENT}::en-US::{token}::{int(time.time() / 14400)}::{secret}"
    return hashlib.sha256(raw.encode()).hexdigest()


async def get_direct_link(session, content_code):
    """Generate a direct download link for a Gofile content code (e.g. 'i1g68y')."""
    headers_base = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9",
        "sec-ch-ua": '"Chromium";v="146", "Not-A.Brand";v="24", "Microsoft Edge";v="146"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "Referer": "https://gofile.io/",
        "user-agent": USER_AGENT,
    }

    # 1. Create guest account
    async with session.post(
        "https://api.gofile.io/accounts", headers=headers_base
    ) as resp:
        acc_data = await resp.json()
        if acc_data.get("status") != "ok":
            raise Exception(f"Failed to create guest account: {acc_data}")
        token = acc_data["data"]["token"]

    # 2. Generate website token
    wt = generate_wt(token)

    # 3. Fetch content info
    content_headers = {
        **headers_base,
        "authorization": f"Bearer {token}",
        "x-bl": "en-US",
        "x-website-token": wt,
    }
    async with session.get(
        f"https://api.gofile.io/contents/{content_code}", headers=content_headers
    ) as resp:
        content_data = await resp.json()
        if content_data.get("status") != "ok":
            raise Exception(f"Failed to fetch content: {content_data}")

    # 4. Extract file links
    data = content_data["data"]
    links = []
    if data["type"] == "folder":
        for child in data.get("children", {}).values():
            if isinstance(child, dict) and "link" in child:
                proxy_url = _build_proxy_url(child["name"], child["link"], token)
                links.append((child["name"], proxy_url))
    elif data["type"] == "file" and "link" in data:
        proxy_url = _build_proxy_url(data["name"], data["link"], token)
        links.append((data["name"], proxy_url))

    if not links:
        raise Exception("No downloadable files found in content")
    return links


def _build_proxy_url(file_name, file_link, token):
    reqdata = json.dumps(
        {"url": file_link, "options": {"headers": {"cookie": f"accountToken={token}"}}}
    )
    return f"{PROXY_BASE}/{urllib.parse.quote(file_name)}?reqdata={urllib.parse.quote(reqdata)}"


# --- Stream Upload Pipelines ---


async def stream_download_to_gofile(download_url, user, message, title=""):
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=False),
        timeout=aiohttp.ClientTimeout(total=60 * DOWNLOAD_TIMEOUT_MINUTES),
    ) as session:
        parsed_url = urllib.parse.urlparse(download_url)
        down_headers = {
            "Accept": "*/*",
            "Referer": f"{parsed_url.scheme}://{parsed_url.netloc}/",
        }
        async with session.get(download_url, headers=down_headers) as resp:
            file_org_name = urllib.parse.unquote(
                os.path.basename(urllib.parse.urlparse(str(resp.url)).path)
            )
            server_filename = parse_header(resp.headers.get("content-disposition", ""))[
                1
            ].get("filename", None)
            if resp.status != 200:
                raise Exception(
                    f"SourceServer Says: {resp.status} ({HTTPStatus(resp.status).phrase})"
                )
            file_size = int(resp.headers.get("content-length", 0)) or None
            if server_filename:
                file_org_name = server_filename
            if file_org_name == "" or len(file_org_name) > 250:
                file_org_name = hashlib.md5(download_url.encode()).hexdigest()
            tk = TimeKeeper(title)
            progress_callback = lambda c, t: prog_callback(
                "Upload", c, t, message, file_org_name, tk
            )
            upload_data = await gofile_upload(
                session,
                user,
                callback_pipe(
                    resp.content.iter_chunked(1024), file_size, progress_callback
                ),
                file_size,
                file_org_name,
                message,
            )
            await _send_result(
                session, user, upload_data, file_org_name, file_size, message
            )


async def stream_tg_to_gofile(event, user, message, title=""):
    tk = TimeKeeper(title)
    progress_callback = lambda c, t: prog_callback(
        "Upload", c, t, message, event.file.name, tk
    )
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(ssl=False),
        timeout=aiohttp.ClientTimeout(total=60 * DOWNLOAD_TIMEOUT_MINUTES),
    ) as session:
        upload_data = await gofile_upload(
            session,
            user,
            callback_pipe(
                download_file(event.client, event.message.document),
                event.file.size,
                progress_callback,
            ),
            event.file.size,
            event.file.name,
            message,
        )
        await _send_result(
            session, user, upload_data, event.file.name, event.file.size, message
        )


async def _send_result(session, user, upload_data, file_name, file_size, message):
    gofile_link = upload_data["downloadPage"]
    content_code = upload_data["parentFolderCode"]
    size_str = humanify(file_size) if file_size else "Unknown"

    if user.get("auto_directlink"):
        try:
            links = await get_direct_link(session, content_code)
            direct_url = links[0][1]
            await message.edit(
                f"**File Name**: {file_name}\n**Size**: {size_str}\nUpload Successful ✅",
                buttons=[
                    [Button.url("Direct Download 📥", direct_url)],
                    [Button.url("Gofile Page 🔗", gofile_link)],
                ],
            )
        except Exception as e:
            logging.warning(f"Direct link generation failed: {e}")
            await message.edit(
                f"**File Name**: {file_name}\n**Size**: {size_str}\nUpload Successful ✅\n⚠️ Direct link failed: {e}",
                buttons=[
                    [Button.url("Gofile Page 🔗", gofile_link)],
                    [
                        Button.inline(
                            "Generate Direct Link 🔗",
                            data=f"dl:{content_code}".encode(),
                        )
                    ],
                ],
            )
    else:
        await message.edit(
            f"**File Name**: {file_name}\n**Size**: {size_str}\nUpload Successful ✅",
            buttons=[
                [Button.url("Gofile Page 🔗", gofile_link)],
                [
                    Button.inline(
                        "Generate Direct Link 🔗", data=f"dl:{content_code}".encode()
                    )
                ],
            ],
        )


# --- Helpers ---


def find_all_urls(message):
    ret = list()
    if message.entities is None:
        return ret
    for entity in message.entities:
        if type(entity) == MessageEntityUrl:
            url = message.text[entity.offset : entity.offset + entity.length]
            if url.startswith("http://") or url.startswith("https://"):
                ret.append(url)
            else:
                ret.append("http://" + url)
    return ret


# --- Bot Setup ---

bot = TelegramClient("gofilepipe", 6, "eb06d4abfb49dc3eeb1aeb98ae0f581e").start(
    bot_token=os.environ["BOT_TOKEN"]
)
mongo_client = MongoClient(os.environ["MONGODB_URI"], server_api=ServerApi("1"))
collection = mongo_client.gofile_pipe.users

direct_reply = {
    "/start": "Hi! I'm a Gofile Transloader bot.\nSend me a file or link and I'll upload it to Gofile.\n\nUse /set_token to set your Gofile API token.\nUse /settings to configure options.",
    "/help": "**Setup:**\n1. Get your API token from https://gofile.io/myProfile\n2. Send it with /set_token\n\n**Usage:**\n• Send any file to upload it to Gofile\n• Send a URL to transload it to Gofile\n\n**Settings:**\n• /directlink_on - Auto-generate direct links\n• /directlink_off - Only show Gofile page link\n• /settings - View current settings",
}


@bot.on(events.NewMessage(func=lambda e: e.is_private))
async def handler(event):
    user = collection.find_one({"chat_id": event.chat_id})
    if user is None:
        sender = await event.get_sender()
        user = {
            "chat_id": event.chat_id,
            "first_name": sender.first_name,
            "last_name": sender.last_name,
            "username": sender.username,
            "allow": False,
        }
        collection.update_one({"chat_id": event.chat_id}, {"$set": user}, upsert=True)

    # Admin commands
    if event.chat_id == int(os.environ["ADMIN_ID"]):
        cmd = event.message.text.split(" ")
        if cmd[0] == "/a":
            collection.update_one({"chat_id": int(cmd[1])}, {"$set": {"allow": True}})
            await event.respond(f"User: {cmd[1]} allowed")
            return
        elif cmd[0] == "/d":
            collection.update_one({"chat_id": int(cmd[1])}, {"$set": {"allow": False}})
            await event.respond(f"User: {cmd[1]} blocked")
            return

    if event.chat_id != int(os.environ["ADMIN_ID"]) and not user.get("allow"):
        await event.respond("You don't have permission to use this bot")
        return

    if event.message.text in direct_reply:
        await event.respond(direct_reply[event.message.text])

    elif event.message.text == "/set_token":
        await event.respond(
            "Send your Gofile API token (Bearer token from your profile):"
        )
        collection.update_one(
            {"chat_id": event.chat_id}, {"$set": {"command": "set_token"}}
        )

    elif event.message.text == "/settings":
        token_status = "✅ Set" if user.get("gofile_token") else "❌ Not set"
        dl_status = "✅ On" if user.get("auto_directlink") else "❌ Off"
        await event.respond(
            f"**⚙️ Settings**\n\n"
            f"**Gofile Token**: {token_status}\n"
            f"**Auto Direct Link**: {dl_status}\n\n"
            f"Use /set_token to update your token\n"
            f"Use /directlink_on or /directlink_off to toggle",
            buttons=[
                [Button.inline("🔄 Toggle Direct Link", data=b"toggle_dl")],
            ],
        )

    elif event.message.text == "/directlink_on":
        collection.update_one(
            {"chat_id": event.chat_id}, {"$set": {"auto_directlink": True}}
        )
        await event.respond("✅ Auto direct link generation enabled.")

    elif event.message.text == "/directlink_off":
        collection.update_one(
            {"chat_id": event.chat_id}, {"$set": {"auto_directlink": False}}
        )
        await event.respond("❌ Auto direct link generation disabled.")

    elif event.message.text == "/cancel":
        await event.respond("Cancelled.")
        collection.update_one({"chat_id": event.chat_id}, {"$set": {"command": ""}})

    elif user.get("command", "") == "set_token":
        token = event.message.text.strip()
        collection.update_one(
            {"chat_id": event.chat_id}, {"$set": {"gofile_token": token, "command": ""}}
        )
        await event.respond("✅ Gofile token saved successfully!")

    elif user.get("gofile_token"):
        msg = None
        try:
            if event.message.document:
                msg = await event.respond("⏳ Uploading...")
                await stream_tg_to_gofile(event, user, msg)
                return
            urls = find_all_urls(event.message)
            url_count = len(urls)
            if url_count == 0:
                return
            msg = await event.respond("⏳ Transloading...")
            for i, url in enumerate(urls):
                try:
                    await stream_download_to_gofile(
                        url,
                        user,
                        msg,
                        "" if url_count == 1 else f"File {i + 1} of {url_count}",
                    )
                except Exception as e2:
                    await msg.reply(f"Error: {e2}\nURL: {url}")
        except Exception as e:
            if msg:
                await msg.edit(f"Error: {e}")
            else:
                await event.reply(f"Error: {e}")
    else:
        await event.respond("Please /set_token first to set your Gofile API token.")


# --- Callback Query Handler (Generate Direct Link button) ---


@bot.on(events.CallbackQuery)
async def callback_handler(event):
    data = event.data.decode()

    if data.startswith("dl:"):
        content_code = data[3:]
        await event.answer("Generating direct link...")
        try:
            async with aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(ssl=False)
            ) as session:
                links = await get_direct_link(session, content_code)
                direct_url = links[0][1]

            msg = await event.get_message()
            # Preserve existing text, add direct link button
            existing_buttons = []
            if msg.buttons:
                for row in msg.buttons:
                    for btn in row:
                        if btn.url:
                            existing_buttons.append([Button.url(btn.text, btn.url)])

            existing_buttons.insert(0, [Button.url("Direct Download 📥", direct_url)])
            await msg.edit(msg.text, buttons=existing_buttons)
        except Exception as e:
            await event.answer(f"Failed: {e}", alert=True)

    elif data == "toggle_dl":
        user = collection.find_one({"chat_id": event.chat_id})
        new_val = not user.get("auto_directlink", False)
        collection.update_one(
            {"chat_id": event.chat_id}, {"$set": {"auto_directlink": new_val}}
        )
        status = "✅ On" if new_val else "❌ Off"
        await event.answer(f"Auto Direct Link: {status}")
        msg = await event.get_message()
        token_status = "✅ Set" if user.get("gofile_token") else "❌ Not set"
        await msg.edit(
            f"**⚙️ Settings**\n\n"
            f"**Gofile Token**: {token_status}\n"
            f"**Auto Direct Link**: {status}\n\n"
            f"Use /set_token to update your token\n"
            f"Use /directlink_on or /directlink_off to toggle",
            buttons=[[Button.inline("🔄 Toggle Direct Link", data=b"toggle_dl")]],
        )


with bot:
    bot.run_until_disconnected()
