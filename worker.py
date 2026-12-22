import asyncio
import base64
import json
import os
import requests
from telethon import TelegramClient, errors, utils
from telethon.sessions import StringSession
from telethon.tl.types import PeerChannel

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION = os.environ["TG_SESSION"]
SOURCE = os.environ["TG_SOURCE"].strip().strip('"').strip("'")
TARGET = os.environ["TG_TARGET"].strip().strip('"').strip("'")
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
        print("Webhook fail:", e, flush=True)


async def get_channel_entity(client, channel_str):
    channel_str = str(channel_str).strip().strip('"').strip("'")

    # 1. Agar @username ya link hai (public channel)
    try:
        numeric_id = int(channel_str)
    except ValueError:
        print(f"Resolving public/username entity: {channel_str}", flush=True)
        return await client.get_entity(channel_str)

    # 2. Agar number hai (-100... ya positive ID)
    real_id, _ = utils.resolve_id(numeric_id)
    print(f"Resolving numeric entity: {channel_str} -> real_id={real_id}", flush=True)

    # Pehle dialogs me dhoondho taaki access_hash mil jaye
    async for dialog in client.iter_dialogs():
        ent = dialog.entity
        if getattr(ent, "id", None) == real_id:
            return ent

    # Agar dialog me nahi mila to direct try karo
    try:
        return await client.get_entity(numeric_id)
    except Exception:
        return await client.get_entity(PeerChannel(real_id))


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
        print("Session unauthorized!", flush=True)
        report(0, END - START, None, "failed_auth", [])
        return

    try:
        source = await get_channel_entity(client, SOURCE)
    except Exception as e:
        print("Source entity error:", type(e).__name__, e, flush=True)
        report(0, END - START, None, "source_error", [])
        return

    try:
        target = await get_channel_entity(client, TARGET)
    except Exception as e:
        print("Target entity error:", type(e).__name__, e, flush=True)
        report(0, END - START, None, "target_error", [])
        return

    ids = PLAYLIST[START:END]
    total = len(ids)
    done = 0
    failed = 0
    done_ids = []

    print(f"Batch started: {START+1}-{END}, total={total}", flush=True)
    report(0, total, None, "running", [])

    for idx, mid in enumerate(ids, 1):
        if mid in SKIP:
            print(f"[{idx}/{total}] Skip {mid} (already done)", flush=True)
            continue

        tmp = f"/tmp/{mid}.mp4"
        success = False

        for attempt in range(2):
            try:
                # Har baar fresh message fetch karo taaki file_reference expire na ho
                msg = await client.get_messages(source, ids=mid)
                if not msg or not msg.media:
                    print(f"[{idx}/{total}] No media for {mid}", flush=True)
                    break

                print(f"[{idx}/{total}] Downloading {mid}...", flush=True)
                path = await client.download_media(msg, file=tmp)

                if not path or not os.path.exists(path):
                    print(f"[{idx}/{total}] Download failed for {mid}", flush=True)
                    break

                size_mb = os.path.getsize(path) / (1024 * 1024)
                print(f"[{idx}/{total}] Uploading {mid} ({size_mb:.1f} MB)...", flush=True)

                await client.send_file(
                    target,
                    path,
                    caption=msg.text or f"Class {mid}",
                    supports_streaming=True,
                )

                done += 1
                done_ids.append(mid)
                success = True
                print(f"[{idx}/{total}] ✅ Done {mid}", flush=True)
                report(done, total, mid, "running", done_ids)

                if os.path.exists(path):
                    os.remove(path)

                await asyncio.sleep(3)
                if done % 20 == 0:
                    print("20 videos done, 30s rest...", flush=True)
                    await asyncio.sleep(30)
                break

            except errors.FloodWaitError as e:
                print(f"FloodWait {e.seconds}s on {mid}", flush=True)
                report(done, total, mid, "flood", done_ids)
                await asyncio.sleep(e.seconds + 5)
                if attempt == 1:
                    failed += 1

            except errors.FileReferenceExpiredError:
                print(f"FileReferenceExpired on {mid}, retrying...", flush=True)
                if os.path.exists(tmp):
                    os.remove(tmp)
                if attempt == 1:
                    failed += 1

            except Exception as e:
                print(f"Error on {mid}: {type(e).__name__}: {e}", flush=True)
                if os.path.exists(tmp):
                    os.remove(tmp)
                if attempt == 1:
                    failed += 1

        if not success and mid not in done_ids and attempt == 1:
            pass

    status = "done" if failed == 0 else "done_with_errors"
    print(f"Batch finished. Done={done}, Failed={failed}", flush=True)
    report(done, total, None, status, done_ids)
    await client.disconnect()


asyncio.run(main())
