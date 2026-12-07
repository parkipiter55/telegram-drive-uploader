import os
import re
import gc
import time
import hmac
import hashlib
import asyncio
import threading
import requests
import uvicorn
from fastapi import FastAPI
from pyrogram import Client, filters
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

ADMIN_ID = 7042880676
LINK_SECRET = "ParsaLinkSecret2026"

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
SCRIPT_URL = os.environ["SCRIPT_URL"]
CUSTOM_DOMAIN = os.environ["CUSTOM_DOMAIN"].rstrip("/")

os.makedirs("sessions", exist_ok=True)
MIN_LIST_SIZE = 2 * 1024 * 1024  # 2 MB
file_descriptions = {}

api = FastAPI()

@api.get("/")
def read_root():
    return {"status": "Running"}

def run_web_server():
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run(api, host="0.0.0.0", port=port)

loop = asyncio.new_event_loop()
asyncio.set_event_loop(loop)

app = Client("sessions/my_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN, workers=4)

transfer_semaphore = asyncio.Semaphore(1)
CHUNK_SIZE = 4 * 1024 * 1024

pending_files = {}
user_state = {}

KNOWN_EXTS = {
    ".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi",
    ".mp3", ".ogg", ".wav", ".flac", ".m4a",
    ".zip", ".rar", ".7z", ".pdf", ".apk", ".exe", ".txt", ".srt", ".jpg", ".png"
}
MENU_TEXTS = {"📂 لیست فایل‌ها", "ℹ️ راهنما", "👤 مشخصات سازنده"}

def is_admin(user):
    return user is not None and user.id == ADMIN_ID

def to_english_digits(text: str) -> str:
    persian = "۰۱۲۳۴۵۶۷۸۹"
    arabic = "٠١٢٣٤٥٦٧٨٩"
    for i in range(10):
        text = text.replace(persian[i], str(i)).replace(arabic[i], str(i))
    return text

def make_hmac(msg: str) -> str:
    return hmac.new(LINK_SECRET.encode("utf-8"), msg.encode("utf-8"), hashlib.sha256).hexdigest()[:16]

def make_pw_hash(drive_id: str, password: str) -> str:
    return hashlib.sha256(f"{drive_id}:{password}:{LINK_SECRET}".encode("utf-8")).hexdigest()[:16]

def progress_bar(current, total):
    percentage = (current * 100 / total) if total else 0
    completed_blocks = int(percentage // 10)
    return "🟩" * completed_blocks + "⬜" * (10 - completed_blocks) + f" {round(percentage, 1)}%"

def human_size(bytes_num):
    bytes_num = float(bytes_num or 0)
    for unit in ['B', 'KB', 'MB', 'GB']:
        if bytes_num < 1024:
            return f"{round(bytes_num, 2)} {unit}"
        bytes_num /= 1024
    return f"{round(bytes_num, 2)} TB"

def is_video_file(mime_type, filename):
    ext = os.path.splitext(filename)[1].lower()
    return (mime_type and mime_type.startswith("video/")) or ext in [".mp4", ".mkv", ".webm", ".mov", ".m4v"]

def sanitize_filename(name: str, orig_ext: str) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|]+', '_', name).strip()
    if not cleaned:
        cleaned = f"file_{int(time.time())}"
    _, new_ext = os.path.splitext(cleaned)
    if orig_ext and new_ext.lower() not in KNOWN_EXTS:
        cleaned += orig_ext
    return cleaned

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
    queue = asyncio.Queue(maxsize=2)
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

def build_exp_prompt(unit: str):
    if unit == "minutes":
        text = (
            "⏳ **ساخت لینک زمان‌دار**\n\n"
            "⏱️ مقیاس فعلی: **دقیقه**\n\n"
            "لطفاً مدت زمان اعتبار لینک را به **عدد** تایپ و ارسال کنید (مثلاً `15` یا `90`):"
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔄 تغییر مقیاس به: ساعت", callback_data="set_unit_hours")],
            [InlineKeyboardButton("❌ لغو", callback_data="cancel_state")]
        ])
    else:
        text = (
            "⏳ **ساخت لینک زمان‌دار**\n\n"
            "🕒 مقیاس فعلی: **ساعت**\n\n"
            "لطفاً مدت زمان اعتبار لینک را به **عدد** تایپ و ارسال کنید (مثلاً `2` یا `24`):"
        )
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔄 تغییر مقیاس به: دقیقه", callback_data="set_unit_minutes")],
            [InlineKeyboardButton("❌ لغو", callback_data="cancel_state")]
        ])
    return text, kb

async def run_upload_job(item, final_filename, status_msg):
    file_id = item["file_id"]
    file_size = item["file_size"]
    mime_type = item["mime_type"]
    chat_id = item["chat_id"]

    if transfer_semaphore.locked():
        try:
            await status_msg.edit_text(f"⏳ **فایل `{final_filename}` در صف انتظار قرار گرفت...**")
        except:
            pass

    async with transfer_semaphore:
        try:
            await status_msg.edit_text(f"🛰️ **در حال دریافت مجوز آپلود برای `{final_filename}`...**")
            init_res = await asyncio.to_thread(gas_request, {
                "action": "createUploadUrl",
                "fileName": final_filename,
                "mimeType": mime_type
            })

            if init_res.get("status") != "success":
                raise Exception(f"خطای گوگل اسکریپت: {init_res.get('message', init_res)}")

            upload_url = init_res["uploadUrl"]
            await status_msg.edit_text(f"🚀 **شروع انتقال مستقیم ({human_size(file_size)})...**")

            upload_res = await stream_telegram_to_drive(file_id, file_size, upload_url, status_msg)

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
                if is_video_file(mime_type, final_filename):
                    kb.append([InlineKeyboardButton("🎬 تماشای آنلاین فیلم", url=watch_link)])
                kb.append([InlineKeyboardButton("⚡ دانلود پرسرعت (کلودفلر)", url=cf_dl_link)])
                kb.append([InlineKeyboardButton("📥 لینک گوگل درایو (عمومی)", url=drive_link)])
                kb.append([
                    InlineKeyboardButton("⏳ لینک زمان‌دار", callback_data=f"exp_{drive_id}"[:64]),
                    InlineKeyboardButton("🔐 لینک رمزدار", callback_data=f"lock_{drive_id}"[:64])
                ])
                kb.append([InlineKeyboardButton("❌ حذف فوری فایل", callback_data=f"del_{drive_id}"[:64])])

                await status_msg.delete()
                text = (
                    f"✅ **فایل با موفقیت آپلود و عمومی شد!**\n\n"
                    f"📦 نام: `{final_filename}`\n"
                    f"📐 حجم: `{human_size(file_size)}`\n\n"
                    f"🔗 **لینک گوگل درایو:**\n`{drive_link}`\n\n"
                    f"⚡ **لینک پرسرعت:**\n`{cf_dl_link}`"
                )
                if is_video_file(mime_type, final_filename):
                    text += f"\n\n🎬 **تماشای آنلاین:**\n`{watch_link}`"

                await app.send_message(chat_id, text, reply_markup=InlineKeyboardMarkup(kb))
            else:
                await status_msg.edit_text("❌ گوگل فایل را تایید نکرد.")
        except Exception as e:
            await status_msg.edit_text(f"❌ خطای سیستم: `{str(e)}`")
        finally:
            gc.collect()

@app.on_message(filters.command("start"))
async def start_command(client, message):
    if not is_admin(message.from_user):
        return await message.reply_text("⛔ این ربات اختصاصی است و شما اجازه دسترسی ندارید.")
    user_state.pop(ADMIN_ID, None)
    welcome = (
        "👋 **به ربات اختصاصی پارسا خوش آمدم!**\n\n"
        "هر فایل یا فیلمی (تا **۲ گیگابایت**) را بفرستید؛ هر فایل رو که فوروارد کنید اونو آپلود می کنم و بعد لینک دانلود مستقیمش رو می فرستم. اگه مدیا باشه لینک تماشا آنلاین هم همراهش ارسال میشه.."
    )
    keyboard = ReplyKeyboardMarkup([
        ["📂 لیست فایل‌ها"],
        ["ℹ️ راهنما", "👤 مشخصات سازنده"]
    ], resize_keyboard=True)
    await message.reply_text(welcome, reply_markup=keyboard)

@app.on_message(filters.regex("^ℹ️ راهنما$"))
async def help_handler(client, message):
    if not is_admin(message.from_user): return
    await message.reply_text(
        "🚀 **راهنما:**\n"
        "۱. فایل را بفرستید و نام دلخواه را وارد کنید.\n"
        "۲. زیر لینک نهایی می‌توانید لینک **زمان‌دار (ساعت/دقیقه)** یا **رمزدار** بسازید.\n"
        "۳. در بخش «📂 لیست فایل‌ها» فایل‌ها از بیشترین حجم مرتب شده‌اند."
    )

@app.on_message(filters.regex("^👤 مشخصات سازنده$"))
async def creator_handler(client, message):
    if not is_admin(message.from_user): return
    await message.reply_text("👤 **مشخصات سازنده:**\n👑 **سازنده:** پارسا صمدی\n📬 **ارتباط:** samadyparsa9@gmail.com")

@app.on_message(filters.regex("^📂 لیست فایل‌ها$"))
async def list_files_handler(client, message):
    if not is_admin(message.from_user): return
    status = await message.reply_text("🔍 **در حال خواندن لیست فایل‌ها (مرتب بر اساس حجم)...**")
    try:
        res = await asyncio.to_thread(gas_request, {"action": "listFiles"})
        if res.get("status") == "success":
            files = [f for f in res.get("files", []) if int(f.get("size") or 0) >= MIN_LIST_SIZE]
            if not files:
                return await status.edit_text("📭 **هیچ فایلی بالای ۲ مگابایت یافت نشد.**")
            buttons = []
            for f in files:
                file_descriptions[f["id"]] = f.get("description") or ""
                size_txt = human_size(f.get("size", 0))
                short_name = f['name'][:28] + ("..." if len(f['name']) > 28 else "")
                buttons.append([InlineKeyboardButton(f"📄 {short_name} ({size_txt})", callback_data=f"manage_{f['id']}"[:64])])
            await status.delete()
            await message.reply_text("📂 **فایل‌های شما (از حجیم‌ترین به سبک‌ترین):**", reply_markup=InlineKeyboardMarkup(buttons))
        else:
            await status.edit_text(f"❌ خطا: {res.get('message', 'نامشخص')}")
    except Exception as e:
        await status.edit_text(f"❌ خطای سیستم: `{str(e)}`")

@app.on_message(filters.document | filters.video | filters.audio)
async def ask_filename_handler(client, message):
    if not is_admin(message.from_user):
        return await message.reply_text("⛔ این ربات اختصاصی است و شما اجازه دسترسی ندارید.")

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
    orig_name = os.path.basename(raw_name)
    _, orig_ext = os.path.splitext(orig_name)

    pid = str(message.id)
    if len(pending_files) > 20:
        pending_files.clear()

    pending_files[pid] = {
        "file_id": media.file_id,
        "file_size": file_size,
        "mime_type": mime_type,
        "orig_name": orig_name,
        "orig_ext": orig_ext,
        "chat_id": message.chat.id
    }
    user_state[ADMIN_ID] = {"mode": "rename", "pid": pid}

    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ ادامه با همین نام", callback_data=f"go_{pid}")],
        [InlineKeyboardButton("❌ لغو", callback_data=f"cancel_{pid}")]
    ])
    await message.reply_text(
        f"📝 **انتخاب نام فایل**\n\n"
        f"📦 نام فعلی: `{orig_name}`\n"
        f"📐 حجم: `{human_size(file_size)}`\n\n"
        f"نام جدید را همینجا تایپ و ارسال کنید (نیازی به نوشتن پسوند نیست) یا روی دکمه ادامه بزنید:",
        reply_markup=kb
    )

@app.on_message(filters.text & ~filters.command("start"))
async def text_state_handler(client, message):
    if not is_admin(message.from_user): return
    txt = message.text.strip()
    if txt in MENU_TEXTS: return

    state = user_state.get(ADMIN_ID)
    if not state:
        return await message.reply_text("فایل یا فیلمی بفرستید تا عملیات را شروع کنم.")

    if state["mode"] == "rename":
        pid = state["pid"]
        item = pending_files.pop(pid, None)
        user_state.pop(ADMIN_ID, None)
        if not item:
            return await message.reply_text("❌ این فایل منقضی شده، دوباره بفرستید.")
        final_name = sanitize_filename(txt, item["orig_ext"])
        status_msg = await message.reply_text(f"🛰️ **نام `{final_name}` ثبت شد! در حال شروع...**")
        asyncio.create_task(run_upload_job(item, final_name, status_msg))

    elif state["mode"] == "add_desc":
        drive_id = state["drive_id"]
        user_state.pop(ADMIN_ID, None)
        wait_msg = await message.reply_text("⏳ **در حال ذخیره توضیحات در گوگل درایو...**")
        try:
            res = await asyncio.to_thread(gas_request, {"action": "setDescription", "fileId": drive_id, "description": txt})
            if res.get("status") == "success":
                file_descriptions[drive_id] = txt
                kb = InlineKeyboardMarkup([[InlineKeyboardButton("🛠️ مشاهده فایل", callback_data=f"manage_{drive_id}"[:64])]])
                await wait_msg.edit_text(f"✅ **توضیحات با موفقیت در گوگل درایو ذخیره شد!**\n\n📝 {txt}", reply_markup=kb)
            else:
                await wait_msg.edit_text(f"❌ خطا در ذخیره توضیحات: {res.get('message', 'نامشخص')}")
        except Exception as e:
            await wait_msg.edit_text(f"❌ خطای سیستم: `{str(e)}`")

    elif state["mode"] == "lock_pw":
        drive_id = state["drive_id"]
        user_state.pop(ADMIN_ID, None)
        phash = make_pw_hash(drive_id, txt)
        sig = make_hmac(f"{drive_id}:pw:{phash}")

        dl_locked = f"{CUSTOM_DOMAIN}/dl/{drive_id}?pw={phash}&sig={sig}"
        watch_locked = f"{CUSTOM_DOMAIN}/watch/{drive_id}?pw={phash}&sig={sig}"

        await message.reply_text(
            f"🔐 **لینک رمزدار با موفقیت ساخته شد!**\n\n"
            f"🔑 رمز عبور: `{txt}`\n\n"
            f"⚡ **لینک دانلود رمزدار:**\n`{dl_locked}`\n\n"
            f"🎬 **لینک تماشای آنلاین رمزدار (مخصوص فیلم):**\n`{watch_locked}`"
        )

    elif state["mode"] == "exp_time":
        num_str = to_english_digits(txt).replace(",", ".")
        try:
            val = float(num_str)
            if val <= 0:
                raise ValueError()
        except ValueError:
            return await message.reply_text("❌ لطفاً فقط یک عدد مثبت و معتبر بفرستید (مثلاً `2` یا `30`).")

        drive_id = state["drive_id"]
        unit = state["unit"]
        user_state.pop(ADMIN_ID, None)

        seconds = int(val * 60) if unit == "minutes" else int(val * 3600)
        if seconds < 10:
            seconds = 10
        unit_fa = "دقیقه" if unit == "minutes" else "ساعت"
        display_val = int(val) if val.is_integer() else val

        exp = int(time.time()) + seconds
        sig = make_hmac(f"{drive_id}:{exp}")
        dl_exp = f"{CUSTOM_DOMAIN}/dl/{drive_id}?exp={exp}&sig={sig}"
        watch_exp = f"{CUSTOM_DOMAIN}/watch/{drive_id}?exp={exp}&sig={sig}"

        await message.reply_text(
            f"⏳ **لینک زمان‌دار با موفقیت ساخته شد!**\n"
            f"🕒 مدت اعتبار: **{display_val} {unit_fa}**\n\n"
            f"⚡ **لینک دانلود پرسرعت:**\n`{dl_exp}`\n\n"
            f"🎬 **لینک تماشای آنلاین (مخصوص فیلم):**\n`{watch_exp}`"
        )

@app.on_callback_query(filters.regex(r"^(go_|cancel_|set_unit_)"))
async def handle_state_buttons(client, callback_query):
    if not is_admin(callback_query.from_user):
        return await callback_query.answer("⛔ دسترسی ندارید", show_alert=True)

    data = callback_query.data

    if data == "cancel_state":
        user_state.pop(ADMIN_ID, None)
        await callback_query.answer("لغو شد")
        return await callback_query.message.edit_text("❌ عملیات لغو شد.")

    if data in ("set_unit_minutes", "set_unit_hours"):
        state = user_state.get(ADMIN_ID)
        if not state or state.get("mode") != "exp_time":
            return await callback_query.answer("این فرم منقضی شده است.", show_alert=True)
        new_unit = "minutes" if data == "set_unit_minutes" else "hours"
        state["unit"] = new_unit
        text, kb = build_exp_prompt(new_unit)
        await callback_query.answer("مقیاس تغییر کرد!")
        return await callback_query.message.edit_text(text, reply_markup=kb)

    if data.startswith("cancel_"):
        pid = data.replace("cancel_", "", 1)
        pending_files.pop(pid, None)
        if user_state.get(ADMIN_ID, {}).get("pid") == pid:
            user_state.pop(ADMIN_ID, None)
        await callback_query.answer("لغو شد")
        return await callback_query.message.edit_text("❌ عملیات آپلود این فایل لغو شد.")

    pid = data.replace("go_", "", 1)
    item = pending_files.pop(pid, None)
    if user_state.get(ADMIN_ID, {}).get("pid") == pid:
        user_state.pop(ADMIN_ID, None)
    if not item:
        return await callback_query.answer("این درخواست منقضی شده است.", show_alert=True)

    await callback_query.answer("شروع انتقال...")
    asyncio.create_task(run_upload_job(item, item["orig_name"], callback_query.message))

@app.on_callback_query(filters.regex(r"^(exp_|lock_|desc_)"))
async def handle_special_links(client, callback_query):
    if not is_admin(callback_query.from_user):
        return await callback_query.answer("⛔ دسترسی ندارید", show_alert=True)

    data = callback_query.data
    if data.startswith("exp_"):
        drive_id = data.replace("exp_", "", 1)
        user_state[ADMIN_ID] = {"mode": "exp_time", "drive_id": drive_id, "unit": "hours"}
        text, kb = build_exp_prompt("hours")
        await callback_query.answer()
        await callback_query.message.reply_text(text, reply_markup=kb)

    elif data.startswith("lock_"):
        drive_id = data.replace("lock_", "", 1)
        user_state[ADMIN_ID] = {"mode": "lock_pw", "drive_id": drive_id}
        await callback_query.answer()
        await callback_query.message.reply_text("🔑 **لطفاً رمز عبور دلخواه برای این فایل را ارسال کنید:**")

    elif data.startswith("desc_"):
        drive_id = data.replace("desc_", "", 1)
        user_state[ADMIN_ID] = {"mode": "add_desc", "drive_id": drive_id}
        await callback_query.answer()
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ لغو", callback_data="cancel_state")]])
        await callback_query.message.reply_text("📝 **لطفاً توضیحات مورد نظر برای این فایل را ارسال کنید:**", reply_markup=kb)

@app.on_callback_query(filters.regex(r"^(manage_|back_list)"))
async def handle_file_management(client, callback_query):
    if not is_admin(callback_query.from_user):
        return await callback_query.answer("⛔ دسترسی ندارید", show_alert=True)

    data = callback_query.data
    if data == "back_list":
        await callback_query.answer()
        try:
            res = await asyncio.to_thread(gas_request, {"action": "listFiles"})
            files = [f for f in res.get("files", []) if int(f.get("size") or 0) >= MIN_LIST_SIZE]
            if not files:
                return await callback_query.message.edit_text("📭 **هیچ فایلی بالای ۲ مگابایت یافت نشد.**")
            buttons = []
            for f in files:
                file_descriptions[f["id"]] = f.get("description") or ""
                size_txt = human_size(f.get("size", 0))
                short_name = f['name'][:28] + ("..." if len(f['name']) > 28 else "")
                buttons.append([InlineKeyboardButton(f"📄 {short_name} ({size_txt})", callback_data=f"manage_{f['id']}"[:64])])
            await callback_query.message.edit_text("📂 **فایل‌های شما (از حجیم‌ترین به سبک‌ترین):**", reply_markup=InlineKeyboardMarkup(buttons))
        except:
            pass
        return

    drive_id = data.replace("manage_", "", 1)
    await callback_query.answer()
    if drive_id not in file_descriptions:
        try:
            info_res = await asyncio.to_thread(gas_request, {"action": "getFileInfo", "fileId": drive_id})
            if info_res.get("status") == "success":
                file_descriptions[drive_id] = (info_res.get("file") or {}).get("description") or ""
        except:
            pass

    desc = file_descriptions.get(drive_id) or ""
    desc_text = f"\n\n📝 **توضیحات:**\n{desc}" if desc else ""
    buttons = InlineKeyboardMarkup([
        [InlineKeyboardButton("🎬 تماشای آنلاین (مخصوص فیلم)", url=f"{CUSTOM_DOMAIN}/watch/{drive_id}")],
        [InlineKeyboardButton("⚡ دانلود پرسرعت (کلودفلر)", url=f"{CUSTOM_DOMAIN}/dl/{drive_id}")],
        [InlineKeyboardButton("📥 لینک گوگل درایو (عمومی)", url=f"https://drive.google.com/uc?export=download&id={drive_id}")],
        [
            InlineKeyboardButton("⏳ لینک زمان‌دار", callback_data=f"exp_{drive_id}"[:64]),
            InlineKeyboardButton("🔐 لینک رمزدار", callback_data=f"lock_{drive_id}"[:64])
        ],
        [InlineKeyboardButton("📝 افزودن توضیحات", callback_data=f"desc_{drive_id}"[:64])],
        [InlineKeyboardButton("❌ حذف کامل این فایل", callback_data=f"del_{drive_id}"[:64])],
        [InlineKeyboardButton("🔙 بازگشت به لیست فایل‌ها", callback_data="back_list")]
    ])
    await callback_query.message.edit_text(f"🛠️ **مدیریت فایل**\n\n🆔 شناسه: `{drive_id}`{desc_text}", reply_markup=buttons)

@app.on_callback_query(filters.regex(r"^del_"))
async def handle_delete_file(client, callback_query):
    if not is_admin(callback_query.from_user):
        return await callback_query.answer("⛔ دسترسی ندارید", show_alert=True)

    drive_id = callback_query.data.replace("del_", "", 1)
    await callback_query.answer("⏳ در حال حذف فایل...")
    try:
        res = await asyncio.to_thread(gas_request, {"action": "deleteFile", "fileId": drive_id})
        if res.get("status") == "success":
            file_descriptions.pop(drive_id, None)
            buttons = [[InlineKeyboardButton("🔙 بازگشت به لیست فایل‌ها", callback_data="back_list")]]
            await callback_query.message.edit_text("🗑️ **این فایل کاملاً از گوگل درایو حذف شد.**", reply_markup=InlineKeyboardMarkup(buttons))
        else:
            await callback_query.message.reply_text(f"❌ خطا در حذف: {res.get('message')}")
    except Exception as e:
        await callback_query.message.reply_text(f"❌ خطای سیستم: `{str(e)}`")

if __name__ == "__main__":
    threading.Thread(target=run_web_server, daemon=True).start()
    app.run()
