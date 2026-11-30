"""Передача новых сообщений Telegram в Kafka

Выполнил студент группы ИУ6-54Б Гайсин М.В.
"""

import asyncio
import csv
import json
import os
import sys
from pathlib import Path

from kafka import KafkaProducer
from telethon import TelegramClient, events
from telethon.errors import UserAlreadyParticipantError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.types import PeerChannel
from telethon.utils import resolve_id

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)

SCRIPT_DIR = Path(__file__).resolve().parent
CHANNELS_FILE = SCRIPT_DIR / "data" / "channels.csv"
with CHANNELS_FILE.open(encoding="utf-8-sig", newline="") as channels_file:
    reader = csv.DictReader(channels_file)
    if reader.fieldnames != ["channel_id"]:
        raise ValueError(
            f"{CHANNELS_FILE} must have a single 'channel_id' column"
        )

    CHANNELS = []
    seen_channels = set()
    for row in reader:
        if None in row:
            raise ValueError(
                f"Unexpected extra column in {CHANNELS_FILE}, "
                f"line {reader.line_num}"
            )

        value = (row["channel_id"] or "").strip()
        if not value:
            continue
        try:
            channel_id = int(value)
        except ValueError as exc:
            raise ValueError(
                f"Invalid channel ID in {CHANNELS_FILE}, "
                f"line {reader.line_num}"
            ) from exc
        if channel_id <= 0:
            raise ValueError(
                f"Channel ID must be positive in {CHANNELS_FILE}, "
                f"line {reader.line_num}"
            )
        if channel_id in seen_channels:
            raise ValueError(
                f"Duplicate channel ID in {CHANNELS_FILE}, "
                f"line {reader.line_num}"
            )
        CHANNELS.append(channel_id)
        seen_channels.add(channel_id)
SESSION_DIR = Path.home() / ".bigdata-homework"
SESSION_DIR.mkdir(parents=True, exist_ok=True)

try:
    API_ID = int(os.environ["TELEGRAM_API_ID"])
    API_HASH = os.environ["TELEGRAM_API_HASH"]
except (KeyError, ValueError) as exc:
    raise SystemExit(
        "Укажите TELEGRAM_API_ID и TELEGRAM_API_HASH в переменных среды"
    ) from exc

if not CHANNELS:
    raise ValueError("Список Telegram-каналов пуст")

BOOTSTRAP_SERVERS = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)
TOPIC = os.environ.get("TELEGRAM_TOPIC", "telegram_messages")

client = TelegramClient(
    str(SESSION_DIR / "telegram_hw3"),
    API_ID,
    API_HASH,
)
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(
        value,
        ensure_ascii=False,
    ).encode("utf-8"),
)


async def send_message(event):
    """Отправляет текст сообщения и данные пользователя в Kafka"""
    sender = await event.get_sender()
    username = (
        getattr(sender, "username", None)
        or getattr(event, "sender_id", None)
        or "unknown"
    )
    chat_id = event.chat_id
    producer.send(
        TOPIC,
        {
            "username": str(username),
            "channel_id": resolve_id(chat_id)[0] if chat_id is not None else None,
            "text": event.raw_text or "",
            "event_time": event.date.isoformat(),
        },
    )


async def main():
    """Подключается к каналам и передаёт новые сообщения в Kafka"""
    try:
        await client.start()
        entities = []
        for channel_id in CHANNELS:
            entity = await client.get_entity(PeerChannel(channel_id))
            try:
                await client(JoinChannelRequest(entity))
            except UserAlreadyParticipantError:
                pass
            entities.append(entity)

        client.add_event_handler(
            send_message,
            events.NewMessage(chats=entities),
        )
        ready_file = os.environ.get("TELEGRAM_READY_FILE")
        if ready_file:
            Path(ready_file).touch()
        print(f"Прослушиваются каналы: {len(entities)}")
        await client.run_until_disconnected()
    finally:
        try:
            producer.flush()
        finally:
            producer.close()
            await client.disconnect()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Остановлено пользователем")
