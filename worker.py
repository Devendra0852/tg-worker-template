import asyncio
import base64
import json
import os
import requests
from telethon import TelegramClient, errors
from telethon.sessions import StringSession
from telethon.tl.types import PeerChannel

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION = os.environ["TG_SESSION"]
SOURCE = os.environ["TG_SOURCE"]
TARGET = os.environ["TG_TARGET"]
PLAYLIST = json.loads(base64.b64decode(os.environ["TG_PLAYLIST"]).decode())
START = int(os.environ["START"])
END = int(os.environ["END"])
SKIP = set(json.loads(base64.b64decode(os.environ["SKIP_IDS"]).decode()))
WEBHOOK = os.environ["WEBHOOK_URL"]
JOB_TOKEN = os.environ["JOB_TOKEN"]

def report(done, total, last_id, status, done_ids):
    try:
        requests.post(
            WEBHOOK,
            json={
                "done": done,
                "total": total,
                "last_id": last_id,
                "status": status,
                "done_ids": done_ids,
            },
            headers={"X-Job-Token": JOB_TOKEN},
            timeout=20,
        )
    except Exception as e:
        print("Webhook fail:", e)

async def get_channel_entity(client, channel_id_str):
    target_id = abs(int(channel_id_str))
    async for dialog in client.iter_dialogs():
        if dialog.entity.id == target_id:
            return dialog.entity
    try:
        return await client.get_entity(PeerChannel(target_id))
    except Exception:
        return await client.get_entity(int(channel_id_str))

async def main():
    client = TelegramClient(
        StringSession(SESSION),
        API_ID,
        API_HASH,
        connection_retries=10,
        retry_delay=2,
        auto_reconnect=True,
    )
    await client.connect()

    if not await client.is_user_authorized():
        report(0, END - START, None, "failed_auth", [])
        return

    try:
        source = await get_channel_entity(client, SOURCE)
    except Exception as e:
        print("Source entity error:", e)
        report(0, END - START, None, "source_error", [])
        return

    try:
        target = await get_channel_entity(client, TARGET)
    except Exception as e:
        print("Target entity error:", e)
        report(0, END - START, None, "target_error", [])
        return

    ids = PLAYLIST[START:END]
    total = len(ids)
    done = 0
    failed = 0
    done_ids = []

    for idx, mid in enumerate(ids, 1):
        if mid in SKIP:
            continue

        tmp = f"/tmp/{mid}.mp4"
        try:
            msg = await client.get_messages(source, ids=mid)
            if not msg or not msg.media:
                failed += 1
                print(f"[{idx}] No media for {mid}")
                report(done, total, mid, "running", done_ids)
                continue

            # ✅ FIX: part_size_kb HATAYA GAYA HAI. download_media sirf (msg, file) leta hai.
            path = await client.download_media(msg, file=tmp)
            if not path:
                failed += 1
                print(f"[{idx}] Download returned None for {mid}")
                continue

            # send_file mein part_size_kb optional hai, lekin workers ke saath use nahi karte.
            await client.send_file(
                target,
                path,
                caption=msg.text or f"Class {mid}",
                supports_streaming=True,
            )
            done += 1
            done_ids.append(mid)
            os.remove(path)
            print(f"[{idx}] Done {mid}")
            report(done, total, mid, "running", done_ids)

            await asyncio.sleep(3)
            if done % 20 == 0:
                await asyncio.sleep(30)

        except errors.FloodWaitError as e:
            print(f"FloodWait {e.seconds}s on {mid}")
            report(done, total, mid, "flood", done_ids)
            await asyncio.sleep(e.seconds + 5)

        except errors.FileReferenceExpiredError:
            print(f"File ref expired on {mid}, refetching...")
            failed += 1

        except Exception as e:
            failed += 1
            print(f"Error on {mid}: {type(e).__name__}: {e}")
            if os.path.exists(tmp):
                os.remove(tmp)

    status = "done" if failed == 0 else "done_with_errors"
    report(done, total, None, status, done_ids)
    await client.disconnect()

asyncio.run(main())
