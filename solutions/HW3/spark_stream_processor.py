"""Обработка сообщений Telegram с помощью Spark Structured Streaming

Выполнил студент группы ИУ6-54Б Гайсин М.В.
"""

import csv
import os
import re
import sys
import time
from collections import Counter
from datetime import datetime
from functools import partial
from itertools import groupby
from pathlib import Path
from threading import Lock

import pyspark
from pyspark.sql import functions as F
from pyspark.sql import types as T

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR.parent / "common"))
from spark_env import get_spark

BOOTSTRAP_SERVERS = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:9092",
)
TOPIC = os.environ.get("TELEGRAM_TOPIC", "telegram_messages")
OUTPUT_DIR = SCRIPT_DIR / "output"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
STOP_FILE = os.environ.get("STREAM_STOP_FILE")
READY_FILE = os.environ.get("STREAM_READY_FILE")
COLLECTION_READY_FILE = os.environ.get("TELEGRAM_READY_FILE")

try:
    DURATION_MINUTES = int(os.environ.get("STREAM_DURATION_MINUTES", "30"))
except ValueError as exc:
    raise ValueError(
        "STREAM_DURATION_MINUTES должно быть целым числом"
    ) from exc

if DURATION_MINUTES < 30:
    raise ValueError(
        "Продолжительность обработки должна быть не менее 30 минут"
    )

RUN_ID = datetime.now().strftime("%Y-%m-%d_%H-%M-%S_%f")
MESSAGE_COUNTS_DIR = OUTPUT_DIR / f"message_counts_{RUN_ID}"
NAMES_OUTPUT_PATH = OUTPUT_DIR / f"proper_names_{RUN_ID}.md"
CHANNEL_NAMES_PATH = OUTPUT_DIR / f"proper_names_by_channel_{RUN_ID}.csv"
WORD_PATTERN = re.compile(r"[А-ЯЁа-яё]+")
ENDING_PATTERN = re.compile(r"[аеёиоуыэюяй]+$", re.IGNORECASE)
MESSAGE_SCHEMA = T.StructType([
    T.StructField("username", T.StringType()),
    T.StructField("channel_id", T.LongType()),
    T.StructField("text", T.StringType()),
    T.StructField("event_time", T.StringType()),
])
cumulative_names = Counter()
channel_names = Counter()
names_lock = Lock()
message_output_lock = Lock()

spark = get_spark(
    "hw3-telegram-streaming",
    packages=[
        "org.apache.spark:spark-sql-kafka-0-10_2.13:"
        f"{pyspark.__version__}"
    ],
)

raw_messages = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)
messages = (
    raw_messages.select(
        F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias(
            "message"
        )
    )
    .select("message.*")
    .withColumn("event_time", F.to_timestamp("event_time"))
    .where(F.col("event_time").isNotNull())
)


def count_messages_by_user(stream, window_duration, watermark):
    """Считает сообщения пользователей в скользящем временном окне"""
    return (
        stream.withWatermark("event_time", watermark)
        .groupBy(
            F.window(
                F.col("event_time"),
                window_duration,
                "30 seconds",
            ),
            F.col("username"),
        )
        .count()
    )


def print_message_counts(batch_df, _batch_id, window_minutes):
    """Выводит всех пользователей в порядке убывания числа сообщений"""
    ordered_counts = batch_df.orderBy("window", F.desc("count"), "username")
    windows = groupby(ordered_counts.toLocalIterator(), key=lambda row: row["window"])
    with message_output_lock:
        for window, counts in windows:
            MESSAGE_COUNTS_DIR.mkdir(exist_ok=True)
            start = window.start.strftime("%Y-%m-%d_%H-%M-%S")
            end = window.end.strftime("%H-%M-%S")
            report_path = MESSAGE_COUNTS_DIR / f"{window_minutes}min_{start}_{end}.csv"
            staged_path = report_path.with_suffix(".tmp")
            with staged_path.open("w", encoding="utf-8-sig", newline="") as report:
                writer = csv.writer(report)
                writer.writerow(["username", "count"])
                print(f"Окно {window_minutes} мин. {window.start} - {window.end}")
                for row in counts:
                    username, count = row["username"], row["count"]
                    print(username, count, sep=", ")
                    writer.writerow([username, count])
            staged_path.replace(report_path)


def normalize_proper_noun(word):
    """Удаляет гласные и «й» с конца русского слова с заглавной буквы"""
    if not word or not WORD_PATTERN.fullmatch(word):
        return None
    if not word[0].isupper():
        return None
    return ENDING_PATTERN.sub("", word) or None


def sorted_name_counts(counts):
    """Сортирует накопленные слова по частоте и алфавиту"""
    return sorted(counts.items(), key=lambda item: (-item[1], item[0]))


def process_names(batch_df, _batch_id):
    """Прибавляет имена из завершённого микропакета к общим частотам"""
    batch_names = Counter()
    batch_channel_names = Counter()
    for row in batch_df.toLocalIterator():
        for word in re.findall(r"[^\W\d_]+", row["text"] or ""):
            normalized = normalize_proper_noun(word)
            if normalized:
                batch_names[normalized] += 1
                if row["channel_id"] is not None:
                    batch_channel_names[(row["channel_id"], normalized)] += 1
    with names_lock:
        cumulative_names.update(batch_names)
        channel_names.update(batch_channel_names)


def save_name_snapshot():
    """Записывает минутный снимок, даже если новых сообщений не было"""
    snapshot_time = datetime.now().astimezone().strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    with names_lock:
        name_counts = sorted_name_counts(cumulative_names)
        by_channel = sorted(
            channel_names.items(),
            key=lambda item: (item[0][0], -item[1], item[0][1]),
        )
    with CHANNEL_NAMES_PATH.open("a", encoding="utf-8-sig", newline="") as report:
        writer = csv.writer(report)
        if report.tell() == 0:
            writer.writerow(["snapshot_time", "channel_id", "rank", "word", "count"])
        for channel_id, counts in groupby(by_channel, key=lambda item: item[0][0]):
            for rank, ((_, word), count) in enumerate(counts, start=1):
                writer.writerow([snapshot_time, channel_id, rank, word, count])
    write_title = (
        not NAMES_OUTPUT_PATH.exists()
        or NAMES_OUTPUT_PATH.stat().st_size == 0
    )
    with NAMES_OUTPUT_PATH.open(
        "a",
        encoding="utf-8",
    ) as output_file:
        if write_title:
            output_file.write("\ufeff# Частоты собственных имён\n\n")
        output_file.write(f"## Снимок за {snapshot_time}\n\n")
        output_file.write("| Собственное имя | Количество |\n")
        output_file.write("|:--|--:|\n")
        if name_counts:
            for word, count in name_counts:
                output_file.write(f"| {word} | {count} |\n")
        else:
            output_file.write("| Нет данных | 0 |\n")
        output_file.write("\n")
    print(
        f"Снимок сохранён: {snapshot_time}, "
        f"уникальных слов: {len(name_counts)}"
    )


counts_1m = count_messages_by_user(messages, "1 minute", "2 minutes")
counts_10m = count_messages_by_user(messages, "10 minutes", "12 minutes")

queries = []
try:
    for counts, minutes in ((counts_1m, 1), (counts_10m, 10)):
        query = (
            counts.writeStream
            .outputMode("complete")
            .foreachBatch(partial(print_message_counts, window_minutes=minutes))
            .trigger(processingTime="30 seconds")
            .start()
        )
        queries.append(query)

    names_query = (
        messages.select("text", "channel_id")
        .writeStream
        .outputMode("append")
        .foreachBatch(process_names)
        .trigger(processingTime="10 seconds")
        .start()
    )
    queries.append(names_query)
    if READY_FILE:
        Path(READY_FILE).write_text("ready", encoding="utf-8")
    print("Spark consumer готов к обработке")

    deadline = next_snapshot = None
    while True:
        now = time.monotonic()
        if deadline is None and (
            not COLLECTION_READY_FILE or Path(COLLECTION_READY_FILE).is_file()
        ):
            deadline = now + DURATION_MINUTES * 60
            next_snapshot = now + 60
        if deadline is not None:
            if now >= next_snapshot:
                save_name_snapshot()
                next_snapshot += 60
            if now >= deadline:
                break
        if STOP_FILE and Path(STOP_FILE).is_file():
            print("Получен сигнал остановки")
            break
        for query in queries:
            if not query.isActive:
                error = query.exception()
                if error is not None:
                    raise error
                raise RuntimeError(
                    "Поток завершился раньше заданного времени"
                )
        spark.streams.awaitAnyTermination(timeout=1)
except KeyboardInterrupt:
    print("Получен сигнал остановки")
finally:
    for query in queries:
        if query.isActive:
            query.stop()
    spark.stop()

print("Топ-10 имён:")
for word, count in sorted_name_counts(cumulative_names)[:10]:
    print(word, count)
