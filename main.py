import os
import re
import math
import time
import asyncio
import threading
import requests
import uvicorn
from fastapi import FastAPI
from pyrogram import Client, filters, idle
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# خواندن تنظیمات از Environment Variables پنل DockHosting
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
SCRIPT_URL = os.environ["SCRIPT_URL"]
CUSTOM_DOMAIN = os.environ["CUSTOM_DOMAIN"].rstrip("/")

os.makedirs("/tmp/downloads", exist_ok=True)
os.makedirs("/tmp/sessions", exist_ok=True)

api = FastAPI()

@api.get("/")
def read_root():
    return {"status": "Running"}

def run_web_server():
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(api, host="0.0.0.0", port=port)

loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

app = Client("/tmp/sessions/my_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN, workers=8)

NUM_DL_WORKERS = 3
dl_workers = [
    Client(f"/tmp/sessions/dl_{i}", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN, no_updates=True)
    for i in range(NUM_DL_WORKERS)
]

def progress_bar(current, total):
    percentage = (current * 100 / total) if total else 0
    completed_blocks = int(percentage // 10)
    return "🟩" * completed_blocks + "⬜" * (10 - completed_blocks) + f" {round(percentage, 1)}%"

def human_size(bytes_num):
    for unit in ['B', 'KB', 'MB', 'GB']:
        if bytes_num < 1024:
            return f"{round(bytes_num, 2)} {unit}"
        bytes_num /= 1024
    return f"{round(bytes_num, 2)} TB"

def is_video_file(mime_type, filename):
    ext = os.path.splitext(filename)[1].lower()
    return (mime_type and mime_type.startswith("video/")) or ext in [".mp4", ".mkv", ".webm", ".mov", ".m4v"]

def gas_request(payload):
    return requests.post(SCRIPT_URL, json=payload, verify=False, timeout=30).json()

def upload_in_chunks(upload_url, file_path, file_size):
    chunk_size = 10 * 1024 * 1024
    last_res = None
    with open(file_path, "rb") as f:
        start = 0
        while start < file_size:
            chunk = f.read(chunk_size)
            end = start + len(chunk) - 1
            headers = {
                "Content-Length": str(len(chunk)),
                "Content-Range": f"bytes {start}-{end}/{file_size}"
            }
            for _ in range(3):
                last_res = requests.put(upload_url, data=chunk, headers=headers, verify=False, timeout=120)
                if last_res.status_code in (200, 201, 308):
                    break
                time.sleep(2)
            if last_res.status_code not in (200, 201, 308):
                raise Exception(f"خطای آپلود گوگل: {last_res.status_code}")
            start += len(chunk)
    return last_res

async def parallel_download(file_id, dest_path, file_size, progress_callback):
    chunk_mb = 1024 * 1024
    total_chunks = math.ceil(file_size / chunk_mb)
    per_worker = math.ceil(total_chunks / NUM_DL_WORKERS)

    with open(dest_path, "wb") as f:
        f.truncate(file_size)

    downloaded = 0
    lock = asyncio.Lock()

    async def download_part(worker, start_chunk, count):
        nonlocal downloaded
        byte_pos = start_chunk * chunk_mb
        with open(dest_path, "r+b") as wf:
            wf.seek(byte_pos)
            async for chunk in worker.stream_media(file_id, limit=count, offset=start_chunk):
                wf.write(chunk)
                async with lock:
                    downloaded += len(chunk)
                    await progress_callback(min(downloaded, file_size), file_size)

    tasks = []
    for i in range(NUM_DL_WORKERS):
        start_c = i * per_worker
        if start_c >= total_chunks:
            break
        count_c = min(per_worker, total_chunks - start_c)
        tasks.append(download_part(dl_workers[i], start_c, count_c))

    await asyncio.gather(*tasks)

@app.on_message(filters.command("start"))
async def start_command(client, message):
    welcome = (
        "👋 **به ربات پرسرعت انتقال و پخش آنلاین گوگل درایو خوش آمدید.**\n\n"
        "هر فایل یا فیلمی را بفرستید؛ لینک دانلود عمومی و لینک تماشای آنلاین در اختیارتان قرار می‌گیرد."
    )
    keyboard = ReplyKeyboardMarkup([
        ["📂 لیست فایل‌ها"],
        ["ℹ️ راهنما", "👤 مشخصات سازنده"]
    ], resize_keyboard=True)
    await message.reply_text(welcome, reply_markup=keyboard)

@app.on_message(filters.regex("ℹ️ راهنما"))
async def help_handler(client, message):
    await message.reply_text("🚀 **راهنما:**\n۱. فایل‌ها و فیلم‌ها را بفرستید تا مستقیم آپلود و عمومی شوند.\n۲. برای فیلم‌ها لینک سایت تماشای آنلاین هم ساخته می‌شود.")

@app.on_message(filters.regex("👤 مشخصات سازنده"))
async def creator_handler(client, message):
    await message.reply_text("👤 **مشخصات سازنده:**\n👑 **سازنده:** پارسا صمدی\n📬 **ارتباط:** samadyparsa9@gmail.com")

@app.on_message(filters.regex("📂 لیست فایل‌ها"))
async def list_files_handler(client, message):
    status = await message.reply_text("🔍 **در حال خواندن لیست فایل‌ها...**")
    try:
        res = await asyncio.to_thread(gas_request, {"action": "listFiles"})
        if res.get("status") == "success":
            files = res.get("files", [])
            if not files:
                return await status.edit_text("📭 **هیچ فایلی یافت نشد.**")
            buttons = [[InlineKeyboardButton(f"📄 {f['name']}", callback_data=f"manage_{f['id']}"[:64])] for f in files]
            await status.delete()
            await message.reply_text("📂 **لیست فایل‌های شما:**", reply_markup=InlineKeyboardMarkup(buttons))
        else:
            await status.edit_text("❌ خطا در دریافت لیست فایل‌ها.")
    except Exception as e:
        await status.edit_text(f"❌ خطای سیستم: `{str(e)}`")

@app.on_message(filters.document | filters.video | filters.audio)
async def process_file(client, message):
    status_msg = await message.reply_text("⏳ **در حال شروع دانلود پرسرعت از تلگرام...**")
    last_update_time = 0.0
    file_path = None

    async def progress(current, total):
        nonlocal last_update_time
        now = time.time()
        if now - last_update_time < 4:
            return
        last_update_time = now
        try:
            await status_msg.edit_text(
                f"📥 **در حال دانلود روی سرور...**\n\n"
                f"{progress_bar(current, total)}\n📊 حجم: {human_size(current)} از {human_size(total)}"
            )
        except:
            pass

    try:
        media = message.document or message.video or message.audio
        file_size = getattr(media, "file_size", 0) or 0
        mime_type = getattr(media, "mime_type", None) or (
            "video/mp4" if message.video else ("audio/mpeg" if message.audio else "application/octet-stream")
        )
        raw_name = getattr(media, "file_name", None) or (
            f"video_{message.id}.mp4" if message.video else (f"audio_{message.id}.mp3" if message.audio else f"file_{message.id}")
        )
        filename = os.path.basename(raw_name)
        file_path = os.path.join("/tmp/downloads", f"{message.id}_{filename}")

        if file_size > 8 * 1024 * 1024:
            try:
                await parallel_download(media.file_id, file_path, file_size, progress)
            except Exception:
                if os.path.exists(file_path):
                    os.remove(file_path)
                file_path = await message.download(file_name=file_path, progress=progress)
        else:
            file_path = await message.download(file_name=file_path, progress=progress)

        actual_size = os.path.getsize(file_path)

        await status_msg.edit_text("🛰️ **در حال دریافت مجوز آپلود از گوگل...**")
        init_res = await asyncio.to_thread(gas_request, {
            "action": "createUploadUrl",
            "fileName": filename,
            "mimeType": mime_type
        })

        if init_res.get("status") != "success":
            raise Exception("خطای مجوز گوگل اسکریپت")
        upload_url = init_res["uploadUrl"]

        await status_msg.edit_text(f"🚀 **در حال آپلود به گوگل درایو...**\n📐 حجم: {human_size(actual_size)}")
        upload_res = await asyncio.to_thread(upload_in_chunks, upload_url, file_path, actual_size)

        if upload_res.status_code in [200, 201]:
            drive_id = None
            try:
                drive_id = upload_res.json().get("id")
            except:
                match = re.search(r'"id"\s*:\s*"([^"]+)"', upload_res.text)
                if match:
                    drive_id = match.group(1).strip()

            if not drive_id:
                return await status_msg.edit_text("❌ خطا: شناسه فایل صادر نشد.")

            await asyncio.to_thread(gas_request, {"action": "makePublic", "fileId": drive_id})

            drive_link = f"https://drive.google.com/uc?export=download&id={drive_id}"
            cf_dl_link = f"{CUSTOM_DOMAIN}/dl/{drive_id}"
            watch_link = f"{CUSTOM_DOMAIN}/watch/{drive_id}"

            kb = []
            if is_video_file(mime_type, filename):
                kb.append([InlineKeyboardButton("🎬 تماشای آنلاین فیلم", url=watch_link)])
            kb.append([InlineKeyboardButton("⚡ دانلود پرسرعت (کلودفلر)", url=cf_dl_link)])
            kb.append([InlineKeyboardButton("📥 لینک گوگل درایو (عمومی)", url=drive_link)])
            kb.append([InlineKeyboardButton("❌ حذف فوری فایل", callback_data=f"del_{drive_id}")])

            await status_msg.delete()
            text = (
                f"✅ **فایل با موفقیت آپلود و عمومی شد!**\n\n"
                f"📦 نام: `{filename}`\n"
                f"📐 حجم: `{human_size(actual_size)}`\n\n"
                f"🔗 **لینک گوگل درایو (عمومی):**\n`{drive_link}`\n\n"
                f"⚡ **لینک پرسرعت:**\n`{cf_dl_link}`"
            )
            if is_video_file(mime_type, filename):
                text += f"\n\n🎬 **تماشای آنلاین:**\n`{watch_link}`"

            await message.reply_text(text, reply_markup=InlineKeyboardMarkup(kb))
        else:
            await status_msg.edit_text("❌ گوگل فایل را ریجکت کرد.")
    except Exception as e:
        await status_msg.edit_text(f"❌ خطای سیستم: `{str(e)}`")
    finally:
        if file_path and os.path.exists(file_path):
            os.remove(file_path)

@app.on_callback_query(filters.regex(r"^(manage_|back_list)"))
async def handle_file_management(client, callback_query):
    data = callback_query.data
    if data == "back_list":
        await callback_query.answer()
        try:
            res = await asyncio.to_thread(gas_request, {"action": "listFiles"})
            buttons = [[InlineKeyboardButton(f"📄 {f['name']}", callback_data=f"manage_{f['id']}"[:64])] for f in res.get("files", [])]
            await callback_query.message.edit_text("📂 **لیست فایل‌های شما:**", reply_markup=InlineKeyboardMarkup(buttons))
        except:
            pass
        return

    drive_id = data.replace("manage_", "", 1)
    await callback_query.answer()
    buttons = InlineKeyboardMarkup([
        [InlineKeyboardButton("🎬 تماشای آنلاین (مخصوص فیلم)", url=f"{CUSTOM_DOMAIN}/watch/{drive_id}")],
        [InlineKeyboardButton("⚡ دانلود پرسرعت (کلودفلر)", url=f"{CUSTOM_DOMAIN}/dl/{drive_id}")],
        [InlineKeyboardButton("📥 لینک گوگل درایو (عمومی)", url=f"https://drive.google.com/uc?export=download&id={drive_id}")],
        [InlineKeyboardButton("❌ حذف کامل این فایل", callback_data=f"del_{drive_id}")],
        [InlineKeyboardButton("🔙 بازگشت به لیست فایل‌ها", callback_data="back_list")]
    ])
    await callback_query.message.edit_text(f"🛠️ **مدیریت فایل**\n\n🆔 شناسه: `{drive_id}`", reply_markup=buttons)

@app.on_callback_query(filters.regex(r"^del_"))
async def handle_delete_file(client, callback_query):
    drive_id = callback_query.data.replace("del_", "", 1)
    await callback_query.answer("⏳ در حال نابودی فایل...")
    try:
        res = await asyncio.to_thread(gas_request, {"action": "deleteFile", "fileId": drive_id})
        if res.get("status") == "success":
            buttons = [[InlineKeyboardButton("🔙 بازگشت به لیست فایل‌ها", callback_data="back_list")]]
            await callback_query.message.edit_text("🗑️ **این فایل کاملاً از گوگل درایو حذف شد.**", reply_markup=InlineKeyboardMarkup(buttons))
        else:
            await callback_query.message.reply_text(f"❌ خطا در حذف: {res.get('message')}")
    except Exception as e:
        await callback_query.message.reply_text(f"❌ خطای سیستم: `{str(e)}`")

async def start_bot():
    await app.start()
    for w in dl_workers:
        await asyncio.sleep(0.5)
        await w.start()
    print("✅ ربات و کارگرهای دانلود موازی با موفقیت روشن شدند!")
    await idle()
    for w in dl_workers:
        await w.stop()
    await app.stop()

if __name__ == "__main__":
    threading.Thread(target=run_web_server, daemon=True).start()
    loop.run_until_complete(start_bot())
