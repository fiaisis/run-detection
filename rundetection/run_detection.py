"""Main module for run detection."""

from __future__ import annotations

import logging
import os
import sys
import time
import typing
from contextlib import contextmanager
from pathlib import Path
from queue import SimpleQueue

from pika import BasicProperties, BlockingConnection, ConnectionParameters, DeliveryMode, PlainCredentials  # type: ignore

from rundetection.exceptions import ReductionMetadataError
from rundetection.health import Heartbeat
from rundetection.ingestion.ingest import ingest
from rundetection.rules.enginx_rules import build_enginx_run_number_cycle_map
from rundetection.specifications import InstrumentSpecification

if typing.TYPE_CHECKING:
    from collections.abc import Callable, Generator

    from pika.adapters.blocking_connection import BlockingChannel  # type: ignore

    from rundetection.job_requests import JobRequest

file_handler = logging.FileHandler(filename="run-detection.log")
stdout_handler = logging.StreamHandler(stream=sys.stdout)
logging.basicConfig(
    handlers=[file_handler, stdout_handler],
    format="[%(asctime)s]-%(name)s-%(levelname)s: %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)
logging.getLogger("pika").setLevel(logging.WARNING)

WATCHED_FILES_QUEUE_NAME = os.environ.get("INGRESS_QUEUE_NAME", "watched-files")
SCHEDULED_JOBS_QUEUE_NAME = os.environ.get("EGRESS_QUEUE_NAME", "scheduled-jobs")
FAILED_WATCHED_FILES_QUEUE_NAME = os.environ.get("FAILURE_QUEUE_NAME", "failed-watched-files")


def get_channel(exchange_name: str, queue_name: str) -> BlockingChannel:
    """
    Given an exchange and queue name, return a blocking channel to the exchange and queue
    :param exchange_name: The exchange name
    :param queue_name: The queue name
    :return: The Blocking Channel.
    """
    credentials = PlainCredentials(
        username=os.environ.get("QUEUE_USER", "guest"), password=os.environ.get("QUEUE_PASSWORD", "guest")
    )
    connection_parameters = ConnectionParameters(
        os.environ.get("QUEUE_HOST", "localhost"), 5672, credentials=credentials
    )
    connection = BlockingConnection(connection_parameters)
    channel = connection.channel()
    channel.exchange_declare(exchange_name, exchange_type="direct", durable=True)
    channel.queue_declare(queue_name, durable=True, arguments={"x-queue-type": "quorum"})
    channel.queue_bind(queue_name, exchange_name, routing_key="")
    return channel


@contextmanager
def managed_channel(queue_name: str) -> Generator[BlockingChannel, None, None]:
    """
    Open a channel for a queue and close its connection when the context exits.
    RabbitMQ can redeliver any messages left unacknowledged on that connection.
    :param queue_name: The name of the queue and its bound exchange.
    :return: A context manager yielding the blocking channel for the queue.
    """
    channel = get_channel(queue_name, queue_name)
    try:
        yield channel
    finally:
        if channel.connection.is_open:
            channel.connection.close()


@contextmanager
def producer(queue_name: str) -> Generator[BlockingChannel, None, None]:
    """
    Open a publisher channel and enable RabbitMQ publisher confirms.
    :param queue_name: The name of the destination queue and its bound exchange.
    :return: A context manager yielding the blocking channel with publisher confirms enabled.
    """
    with managed_channel(queue_name) as channel:
        channel.confirm_delivery()
        yield channel


def get_next_message(channel: BlockingChannel, queue_name: str) -> tuple[int, bytes] | None:
    """
    Get one message from RabbitMQ without acknowledging it.
    :param channel: The blocking channel for the source queue.
    :param queue_name: The source queue name.
    :return: The delivery tag and message body, or None if the queue is empty.
    """
    method_frame, _, body = channel.basic_get(queue_name)
    if method_frame is None:
        return None

    return method_frame.delivery_tag, body


def process_message(
    body: bytes,
    pending_scheduled_jobs_queue: SimpleQueue[JobRequest],
    pending_failed_watched_files_queue: SimpleQueue[bytes],
    *,
    is_retry: bool,
) -> None:
    """
    Check the file against its instrument specification and collect any job requests.
    Save failed file messages for retry, except new files rejected for invalid metadata.
    :param body: The message body containing the instrument data file path.
    :param pending_scheduled_jobs_queue: The local queue for job requests.
    :param pending_failed_watched_files_queue: The local queue for file messages that need a retry.
    :param is_retry: Whether the message came from the failed watched files queue.
    :return: None.
    """
    try:
        data_path = Path(body.decode())
        logger.info("Processing file: %s", data_path)
        run = ingest(data_path)
        specification = InstrumentSpecification(run.instrument)
        specification.verify(run)
        if run.will_reduce:
            logger.info("Specification met for run: %s", run)
            pending_scheduled_jobs_queue.put(run)
            for request in run.additional_requests:
                pending_scheduled_jobs_queue.put(request)
        else:
            logger.info("Specification not met, skipping run: %s", run)
    except InterruptedError:
        raise
    except Exception as exc:
        if not is_retry and isinstance(exc, ReductionMetadataError):
            logger.exception("Problem with metadata, cannot reduce, skipping message")
        else:
            logger.exception("Problem processing message: %s", body)
            if body:
                pending_failed_watched_files_queue.put(body)


def process_messages(watched_files_channel: BlockingChannel, failed_watched_files_channel: BlockingChannel) -> None:
    """
    Read and process at most one new file message and one retry.
    Publish the collected outputs before acknowledging either input.
    :param watched_files_channel: The blocking channel for new file messages.
    :param failed_watched_files_channel: The blocking channel for previously failed file messages.
    :return: None.
    """
    pending_scheduled_jobs_queue: SimpleQueue[JobRequest] = SimpleQueue()
    pending_failed_watched_files_queue: SimpleQueue[bytes] = SimpleQueue()
    pending_acknowledgments: list[tuple[BlockingChannel, int]] = []

    for channel, queue_name in (
        (watched_files_channel, WATCHED_FILES_QUEUE_NAME),
        (failed_watched_files_channel, FAILED_WATCHED_FILES_QUEUE_NAME),
    ):
        message = get_next_message(channel, queue_name)
        if message is None:
            continue

        delivery_tag, body = message
        try:
            process_message(
                body,
                pending_scheduled_jobs_queue,
                pending_failed_watched_files_queue,
                is_retry=queue_name != WATCHED_FILES_QUEUE_NAME,
            )
        except InterruptedError:
            logger.info("Processing interrupted, returning message %s to %s", delivery_tag, queue_name)
            channel.basic_nack(delivery_tag, requeue=True)
            raise
        pending_acknowledgments.append((channel, delivery_tag))

    publish_messages(
        pending_scheduled_jobs_queue, SCHEDULED_JOBS_QUEUE_NAME, lambda request: request.to_json_string().encode()
    )
    publish_messages(pending_failed_watched_files_queue, FAILED_WATCHED_FILES_QUEUE_NAME, lambda body: body)

    for channel, delivery_tag in pending_acknowledgments:
        channel.basic_ack(delivery_tag)


def publish_messages[Message](
    messages: SimpleQueue[Message], queue_name: str, encode: Callable[[Message], bytes]
) -> None:
    """
    Drain the local queue and wait for RabbitMQ to confirm each publication.
    :param messages: The local queue of messages to publish.
    :param queue_name: The name of the destination queue and its bound exchange.
    :param encode: The function that converts a queued message to its RabbitMQ body.
    :return: None.
    """
    if messages.empty():
        return

    with producer(queue_name) as channel:
        while not messages.empty():
            body = encode(messages.get())
            logger.info("Publishing message to %s", queue_name)
            channel.basic_publish(
                queue_name,
                "",
                body,
                properties=BasicProperties(delivery_mode=DeliveryMode.Persistent),
                mandatory=True,
            )


def start_run_detection() -> None:
    """
    Poll the ingress and failure queues for deliveries.
    Close both consumer connections after a loop error so RabbitMQ can redeliver
    unacknowledged messages. Wait 30 seconds before reconnecting.
    :return: None.
    """
    logger.info("Starting Run Detection")
    while True:
        try:
            with (
                managed_channel(WATCHED_FILES_QUEUE_NAME) as watched_files_channel,
                managed_channel(FAILED_WATCHED_FILES_QUEUE_NAME) as failed_watched_files_channel,
            ):
                watched_files_channel.basic_qos(prefetch_count=1)
                failed_watched_files_channel.basic_qos(prefetch_count=1)
                while True:
                    process_messages(watched_files_channel, failed_watched_files_channel)
                    time.sleep(0.1)
        except Exception:
            logger.exception("Uncaught error occurred in main loop. Restarting in 30 seconds...")
            time.sleep(30)


def verify_archive_access() -> None:
    """Log archive access."""
    if Path("/archive", "NDXALF").exists():
        logger.info("The archive has been mounted correctly, and can be accessed.")
    else:
        logger.error("The archive has not been mounted correctly, and cannot be accessed.")


def pre_build_enginx_cycle_mapping() -> None:
    """
    Make an initial call to the enginx run_number_cycle_map to ensure it is cached ahead of time.
    :return: None
    """
    build_enginx_run_number_cycle_map()


def main() -> None:
    """
    Entry point for run detection
    :return: None.
    """
    verify_archive_access()
    heart_beat = Heartbeat()
    heart_beat.start()
    build_enginx_run_number_cycle_map()
    try:
        start_run_detection()
    finally:
        heart_beat.stop()


if __name__ == "__main__":
    main()
