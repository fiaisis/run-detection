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
    from collections.abc import Generator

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

INGRESS_QUEUE_NAME = os.environ.get("INGRESS_QUEUE_NAME", "watched-files")
EGRESS_QUEUE_NAME = os.environ.get("EGRESS_QUEUE_NAME", "scheduled-jobs")
FAILURE_QUEUE_NAME = os.environ.get("FAILURE_QUEUE_NAME", "failed-watched-files")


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
    """Close the connection when finished, returning any unacked deliveries to RabbitMQ."""
    channel = get_channel(queue_name, queue_name)
    try:
        yield channel
    finally:
        if channel.connection.is_open:
            channel.connection.close()


@contextmanager
def producer(queue_name: str) -> Generator[BlockingChannel, None, None]:
    """Create a publisher that waits for RabbitMQ to confirm each message."""
    with managed_channel(queue_name) as channel:
        channel.confirm_delivery()
        yield channel


def process_message(message: str, notification_queue: SimpleQueue[JobRequest]) -> None:
    """
    Process the incoming message. If the message should result in an upstream notification, it will put the message on
    the given notification queue
    :param message: The message to process
    :param notification_queue: The notification queue to update
    :return: None.
    """
    logger.info("Proccessing message: %s", message)
    data_path = Path(message)
    run = ingest(data_path)
    specification = InstrumentSpecification(run.instrument)
    specification.verify(run)
    if run.will_reduce:
        logger.info("specification met for run: %s", run)
        notification_queue.put(run)
        for request in run.additional_requests:
            notification_queue.put(request)
    else:
        logger.info("Specification not met, skipping run: %s", run)


def process_delivery(channel: BlockingChannel, queue_name: str) -> None:
    """Handle one delivery, acknowledging it after any required publication."""
    method_frame, _, body = channel.basic_get(queue_name)
    if method_frame is None:
        return

    notification_queue: SimpleQueue[JobRequest] = SimpleQueue()
    try:
        process_message(body.decode(), notification_queue)
    except InterruptedError:
        logger.info("Process interrupted, nacking message %s", method_frame.delivery_tag)
        channel.basic_nack(method_frame.delivery_tag, requeue=True)
        raise
    except Exception as exc:
        if queue_name == INGRESS_QUEUE_NAME and isinstance(exc, ReductionMetadataError):
            logger.exception("Problem with metadata, cannot reduce, skipping message")
        else:
            logger.exception("Problem processing message: %s", body)
            if body:
                with producer(FAILURE_QUEUE_NAME) as publisher:
                    publisher.basic_publish(
                        FAILURE_QUEUE_NAME,
                        "",
                        body,
                        properties=BasicProperties(delivery_mode=DeliveryMode.Persistent),
                        mandatory=True,
                    )
    else:
        process_notifications(notification_queue)

    # If the connection closes before this ack, RabbitMQ can redeliver the source message.
    logger.info("Acking message %s", method_frame.delivery_tag)
    channel.basic_ack(method_frame.delivery_tag)


def process_messages(channel: BlockingChannel, failure_channel: BlockingChannel) -> None:
    """Attempt to handle one delivery from each input queue."""
    process_delivery(channel, INGRESS_QUEUE_NAME)
    process_delivery(failure_channel, FAILURE_QUEUE_NAME)


def process_notifications(notification_queue: SimpleQueue[JobRequest]) -> None:
    """Publish all jobs generated by one delivery."""
    if notification_queue.empty():
        return

    with producer(EGRESS_QUEUE_NAME) as channel:
        while not notification_queue.empty():
            detected_run = notification_queue.get()
            logger.info("Sending notification for run: %s", detected_run.run_number)
            channel.basic_publish(
                EGRESS_QUEUE_NAME,
                "",
                detected_run.to_json_string().encode(),
                properties=BasicProperties(delivery_mode=DeliveryMode.Persistent),
                mandatory=True,
            )


def start_run_detection() -> None:
    """Poll both input queues, reopening connections after a processing loop error."""
    logger.info("Starting Run Detection")
    while True:
        try:
            with (
                managed_channel(INGRESS_QUEUE_NAME) as consumer_channel,
                managed_channel(FAILURE_QUEUE_NAME) as failure_channel,
            ):
                consumer_channel.basic_qos(prefetch_count=1)
                failure_channel.basic_qos(prefetch_count=1)
                while True:
                    process_messages(consumer_channel, failure_channel)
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
