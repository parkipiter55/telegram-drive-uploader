import os
import re
import gc
import time
import asyncio
import threading
import requests
import uvicorn
from fastapi import FastAPI
from pyrogram import Client, filters
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# خواندن تنظیمات از Environment Variables پنل DockHosting
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
SCRIPT_URL = os.environ["SCRIPT_URL"]
CUSTOM_DOMAIN = os.environ["CUSTOM_DOMAIN"].rstrip("/")

os.makedirs("sessions", exist_ok=True)

api = FastAPI()

@api.get("/")
def read_root():
    return {"status": "Running"}

def run_web_server():
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(api, host="0.0.0.0", port=port)

loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

# فقط یک کلاینت سبک برای مصرف رم حداقلی روی پلن 256MB
app = Client("sessions/my_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN, workers=4)

# قفل صف: هم‌زمان فقط یک فایل سنگین پردازش شود تا رم پر نشود
transfer_semaphore = asyncio.Semaphore(1)
CHUNK_SIZE = 4 * 1024 * 1024  # 4 مگابایت (ضریب دقیق 256KB مورد نیاز گوگل درایو)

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

def put_chunk_with_retry(session, upload_url, part, start, end, total_size):
    headers = {
        "Content-Length": str(len(part)),
        "Content-Range": f"bytes {start}-{end}/{total_size}"
    }
    last_res = None
    for attempt in range(5):
        try:
            last_res = session.put(upload_url, data=part, headers=headers, verify=False, timeout=120)
            if last_res.status_code in (200, 201, 308):
                return last_res
        except requests.RequestException:
            pass
        time.sleep(2 * (attempt + 1))
    code = last_res.status_code if last_res is not None else "NetworkError"
    raise Exception(f"خطای آپلود تکه به گوگل: {code}")

async def stream_telegram_to_drive(file_id, file_size, upload_url, status_msg):
    queue = asyncio.Queue(maxsize=2)  # حداکثر 8 مگابایت بافر در رم
    uploaded_bytes = 0
    last_ui_time = 0.0
    final_res = None

    async def tg_downloader():
        buf = bytearray()
        sent_offset = 0
        try:
            async for tg_chunk in app.stream_media(file_id):
                buf.extend(tg_chunk)
                while len(buf) >= CHUNK_SIZE:
                    part = bytes(buf[:CHUNK_SIZE])
                    del buf[:CHUNK_SIZE]
                    start = sent_offset
                    end = start + len(part) - 1
                    sent_offset += len(part)
                    await queue.put((part, start, end))

            if len(buf) > 0:
                part = bytes(buf)
                buf.clear()
                start = sent_offset
                end = start + len(part) - 1
                sent_offset += len(part)
                await queue.put((part, start, end))

            if sent_offset != file_size:
                raise Exception(f"انتقال ناقص از تلگرام ({human_size(sent_offset)} از {human_size(file_size)})")
        finally:
            await queue.put(None)

    async def drive_uploader():
        nonlocal uploaded_bytes, last_ui_time, final_res
        with requests.Session() as sess:
            while True:
                item = await queue.get()
                if item is None:
                    break
                part, start, end = item
                res = await asyncio.to_thread(put_chunk_with_retry, sess, upload_url, part, start, end, file_size)
                uploaded_bytes += len(part)
                del part

                if res.status_code in (200, 201):
                    final_res = res

                now = time.time()
                if now - last_ui_time >= 7 or uploaded_bytes == file_size:
                    last_ui_time = now
                    try:
                        await status_msg.edit_text(
                            f"🚀 **در حال انتقال مستقیم به گوگل درایو...**\n\n"
                            f"{progress_bar(uploaded_bytes, file_size)}\n"
                            f"📊 {human_size(uploaded_bytes)} از {human_size(file_size)}"
                        )
                    except:
                        pass

    dl_task = asyncio.create_task(tg_downloader())
    ul_task = asyncio.create_task(drive_uploader())

    done, pending = await asyncio.wait([dl_task, ul_task], return_when=asyncio.FIRST_EXCEPTION)

    for task in pending:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    for task in done:
        exc = task.exception()
        if exc:
            raise exc

    return final_res

@app.on_message(filters.command("start"))
async def start_command(client, message):
    welcome = (
        "👋 **به ربات انتقال مستقیم و پرسرعت گوگل درایو خوش آمدید.**\n\n"
        "فایل‌ها و فیلم‌های خود را تا **۲ گیگابایت** بفرستید تا بدون اشغال فضا، مستقیم آپلود و عمومی شوند."
    )
    keyboard = ReplyKeyboardMarkup([
        ["📂 لیست فایل‌ها"],
        ["ℹ️ راهنما", "👤 مشخصات سازنده"]
    ], resize_keyboard=True)
    await message.reply_text(welcome, reply_markup=keyboard)

@app.on_message(filters.regex("ℹ️ راهنما"))
async def help_handler(client, message):
    await message.reply_text(
        "🚀 **راهنما:**\n"
        "۱. هر فایل یا فیلمی (تا ۲ گیگابایت) بفرستید، مستقیم استریم و در گوگل درایو عمومی می‌شود.\n"
        "۲. اگر چند فایل هم‌زمان بفرستید، به نوبت در صف قرار می‌گیرند.\n"
        "۳. برای فیلم‌ها دکمه سایت تماشای آنلاین هم ساخته می‌شود."
    )

@app.on_message(filters.regex("👤 مشخصات سازنده"))
async def creator_handler(client, message):
    await message.reply_text("👤 **مشخصات سازنده:**\n👑 **سازنده:** پارسا صمدی\n📬 **ارتباط:** parsa@qrypty.com")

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
            await status.edit_text(f"❌ خطا: {res.get('message', 'نامشخص')}")
    except Exception as e:
        await status.edit_text(f"❌ خطای سیستم: `{str(e)}`")

@app.on_message(filters.document | filters.video | filters.audio)
async def process_file(client, message):
    media = message.document or message.video or message.audio
    file_size = getattr(media, "file_size", 0) or 0
    if file_size <= 0:
        return await message.reply_text("❌ حجم فایل نامعتبر یا خالی است.")

    mime_type = getattr(media, "mime_type", None) or (
        "video/mp4" if message.video else ("audio/mpeg" if message.audio else "application/octet-stream")
    )
    raw_name = getattr(media, "file_name", None) or (
        f"video_{message.id}.mp4" if message.video else (f"audio_{message.id}.mp3" if message.audio else f"file_{message.id}")
    )
    filename = os.path.basename(raw_name)

    if transfer_semaphore.locked():
        status_msg = await message.reply_text(f"⏳ **فایل `{filename}` در صف انتظار قرار گرفت...**\nبلافاصله بعد از فایل قبلی شروع می‌شود.")
    else:
        status_msg = await message.reply_text("🛰️ **در حال آماده‌سازی انتقال مستقیم...**")

    async with transfer_semaphore:
        try:
            await status_msg.edit_text("🛰️ **در حال دریافت مجوز آپلود از گوگل...**")
            init_res = await asyncio.to_thread(gas_request, {
                "action": "createUploadUrl",
                "fileName": filename,
                "mimeType": mime_type
            })

            if init_res.get("status") != "success":
                raise Exception(f"خطای گوگل اسکریپت: {init_res.get('message', init_res)}")

            upload_url = init_res["uploadUrl"]
            await status_msg.edit_text(f"🚀 **شروع انتقال مستقیم ({human_size(file_size)})...**")

            upload_res = await stream_telegram_to_drive(media.file_id, file_size, upload_url, status_msg)

            if upload_res and upload_res.status_code in [200, 201]:
                drive_id = None
                try:
                    drive_id = upload_res.json().get("id")
                except:
                    match = re.search(r'"id"\s*:\s*"([^"]+)"', upload_res.text)
                    if match:
                        drive_id = match.group(1).strip()

                if not drive_id:
                    return await status_msg.edit_text("❌ خطا: سرور گوگل شناسه معتبری صادر نکرد.")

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
                    f"📐 حجم: `{human_size(file_size)}`\n\n"
                    f"🔗 **لینک گوگل درایو (عمومی):**\n`{drive_link}`\n\n"
                    f"⚡ **لینک پرسرعت:**\n`{cf_dl_link}`"
                )
                if is_video_file(mime_type, filename):
                    text += f"\n\n🎬 **تماشای آنلاین:**\n`{watch_link}`"

                await message.reply_text(text, reply_markup=InlineKeyboardMarkup(kb))
            else:
                await status_msg.edit_text("❌ گوگل فایل را تایید نکرد.")
        except Exception as e:
            await status_msg.edit_text(f"❌ خطای سیستم: `{str(e)}`")
        finally:
            gc.collect()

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
    await callback_query.answer("⏳ در حال حذف فایل...")
    try:
        res = await asyncio.to_thread(gas_request, {"action": "deleteFile", "fileId": drive_id})
        if res.get("status") == "success":
            buttons = [[InlineKeyboardButton("🔙 بازگشت به لیست فایل‌ها", callback_data="back_list")]]
            await callback_query.message.edit_text("🗑️ **این فایل کاملاً از گوگل درایو حذف شد.**", reply_markup=InlineKeyboardMarkup(buttons))
        else:
            await callback_query.message.reply_text(f"❌ خطا در حذف: {res.get('message')}")
    except Exception as e:
        await callback_query.message.reply_text(f"❌ خطای سیستم: `{str(e)}`")

if __name__ == "__main__":
    threading.Thread(target=run_web_server, daemon=True).start()
    app.run()
