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


def process_message(message: str, pending_scheduled_jobs_queue: SimpleQueue[JobRequest]) -> None:
    """
    Process the incoming message. If the message should result in an upstream notification, it will put the message on
    the local queue of job requests to publish
    :param message: The message to process
    :param pending_scheduled_jobs_queue: The local queue of job requests to publish
    :return: None.
    """
    logger.info("Proccessing message: %s", message)
    data_path = Path(message)
    run = ingest(data_path)
    specification = InstrumentSpecification(run.instrument)
    specification.verify(run)
    if run.will_reduce:
        logger.info("specification met for run: %s", run)
        pending_scheduled_jobs_queue.put(run)
        for request in run.additional_requests:
            pending_scheduled_jobs_queue.put(request)
    else:
        logger.info("Specification not met, skipping run: %s", run)


def process_next_file_message(
    channel: BlockingChannel,
    queue_name: str,
    pending_scheduled_jobs_queue: SimpleQueue[JobRequest],
    pending_failed_watched_files_queue: SimpleQueue[bytes],
) -> int | None:
    """
    Read one file message and collect its job requests or a failure message for publication.
    If processing is interrupted, return the message to its source queue and raise the error.
    :param channel: The blocking channel for the source queue.
    :param queue_name: The source queue name.
    :param pending_scheduled_jobs_queue: The local queue for job requests.
    :param pending_failed_watched_files_queue: The local queue for file messages that need a retry.
    :return: The delivery tag to acknowledge after publishing, or None if the source queue is empty.
    """
    method_frame, _, body = channel.basic_get(queue_name)
    if method_frame is None:
        return None

    delivery_tag: int = method_frame.delivery_tag
    try:
        process_message(body.decode(), pending_scheduled_jobs_queue)
    except InterruptedError:
        logger.info("Process interrupted, nacking message %s", delivery_tag)
        channel.basic_nack(delivery_tag, requeue=True)
        raise
    except Exception as exc:
        if queue_name == WATCHED_FILES_QUEUE_NAME and isinstance(exc, ReductionMetadataError):
            logger.exception("Problem with metadata, cannot reduce, skipping message")
        else:
            logger.exception("Problem processing message: %s", body)
            if body:
                pending_failed_watched_files_queue.put(body)

    return delivery_tag


def process_watched_files(
    watched_files_channel: BlockingChannel, failed_watched_files_channel: BlockingChannel
) -> None:
    """
    Process at most one new file and one retry, collecting their outputs in shared local queues.
    Acknowledge both input messages once RabbitMQ confirms all job requests and failure messages.
    If publication fails, leave the inputs available for redelivery when the connections close.
    :param watched_files_channel: The blocking channel for new file messages.
    :param failed_watched_files_channel: The blocking channel for previously failed file messages.
    :return: None.
    """
    pending_scheduled_jobs_queue: SimpleQueue[JobRequest] = SimpleQueue()
    pending_failed_watched_files_queue: SimpleQueue[bytes] = SimpleQueue()
    ingress_tag = process_next_file_message(
        watched_files_channel,
        WATCHED_FILES_QUEUE_NAME,
        pending_scheduled_jobs_queue,
        pending_failed_watched_files_queue,
    )
    failure_tag = process_next_file_message(
        failed_watched_files_channel,
        FAILED_WATCHED_FILES_QUEUE_NAME,
        pending_scheduled_jobs_queue,
        pending_failed_watched_files_queue,
    )

    publish_messages(
        pending_scheduled_jobs_queue, SCHEDULED_JOBS_QUEUE_NAME, lambda request: request.to_json_string().encode()
    )
    publish_messages(pending_failed_watched_files_queue, FAILED_WATCHED_FILES_QUEUE_NAME, lambda body: body)

    if ingress_tag is not None:
        watched_files_channel.basic_ack(ingress_tag)
    if failure_tag is not None:
        failed_watched_files_channel.basic_ack(failure_tag)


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
                    process_watched_files(watched_files_channel, failed_watched_files_channel)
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
