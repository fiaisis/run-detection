"""Tests for run detection module."""

import logging
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import pytest
from pika import DeliveryMode
from pika.exceptions import NackError, UnroutableError

from rundetection.exceptions import ReductionMetadataError
from rundetection.ingestion.ingest import JobRequest
from rundetection.run_detection import (
    get_channel,
    main,
    process_message,
    process_messages,
    start_run_detection,
    verify_archive_access,
)


@patch("rundetection.run_detection.ingest")
@patch("rundetection.run_detection.InstrumentSpecification")
def test_process_message(
    mock_instrument_spec,
    mock_ingest,
):
    """
    Test that process message loads the correct spec and calls ingest
    :param mock_instrument_spec: Mock Specification class
    :param mock_ingest: Mock ingest function
    :return: None.
    """
    mock_additional_request = MagicMock(spec=JobRequest)
    mock_request = JobRequest(
        1,
        "inst",
        "title",
        "num",
        Path(),
        "start",
        "end",
        1,
        1,
        "users",
        additional_requests=[mock_additional_request],
    )
    mock_request.additional_requests = [mock_additional_request]
    mock_ingest.return_value = mock_request
    mock_spec = Mock()
    mock_instrument_spec.return_value = mock_spec

    result = process_message(b"some/path/nexus.nxs", is_retry=False)

    assert result.job_requests == (mock_request, mock_additional_request)
    assert result.retry_message is None


@patch("rundetection.run_detection.ingest")
@patch("rundetection.run_detection.InstrumentSpecification")
def test_process_message_no_notification(mock_instrument_spec, mock_ingest):
    """
    Test that a run that does not meet the specification produces no job requests.
    :param mock_instrument_spec: Mock Spec class
    :param mock_ingest: Mock ingest function
    :return: None.
    """
    mock_additional_request = MagicMock(spec=JobRequest)
    mock_request = JobRequest(
        1,
        "inst",
        "title",
        "num",
        Path(),
        "start",
        "end",
        1,
        1,
        "users",
        additional_requests=[mock_additional_request],
    )
    mock_request.will_reduce = False
    mock_request.additional_runs = [mock_additional_request]
    mock_ingest.return_value = mock_request
    mock_spec = Mock()
    mock_instrument_spec.return_value = mock_spec

    result = process_message(b"some/path/nexus.nxs", is_retry=False)

    assert not result.job_requests
    assert result.retry_message is None


@pytest.mark.parametrize("is_retry", [False, True])
@patch("rundetection.run_detection.ingest", side_effect=ReductionMetadataError)
def test_process_message_with_invalid_metadata(mock_ingest, is_retry):
    """Only retain the invalid metadata message when it is already on the retry path."""
    body = b"/archive/run.nxs"

    result = process_message(body, is_retry=is_retry)

    mock_ingest.assert_called_once_with(Path(body.decode()))
    assert not result.job_requests
    assert result.retry_message == (body if is_retry else None)


@pytest.mark.parametrize("from_failure_queue", [False, True])
@pytest.mark.parametrize("processing_fails", [False, True])
@pytest.mark.parametrize("publish_error", [None, KeyboardInterrupt, NackError, UnroutableError])
def test_ack_waits_for_confirmed_publication(from_failure_queue, processing_fails, publish_error):
    """Keep each source delivery unacked until its jobs or failure message are confirmed."""
    consumer, failure_consumer, publisher = Mock(), Mock(), Mock()
    consumer.basic_get.return_value = (None, None, None)
    failure_consumer.basic_get.return_value = (None, None, None)
    source = failure_consumer if from_failure_queue else consumer
    source.basic_get.return_value = (Mock(delivery_tag=1), None, b"/archive/run.nxs")

    def ingest_file(path):
        assert path == Path("/archive/run.nxs")
        if processing_fails:
            raise RuntimeError
        additional_request = Mock(run_number=2)
        additional_request.to_json_string.return_value = "2"
        request = Mock(run_number=1, will_reduce=True, additional_requests=[additional_request])
        request.to_json_string.return_value = "1"
        return request

    expected_exchange = "failed-watched-files" if processing_fails else "scheduled-jobs"
    expected_bodies = [b"/archive/run.nxs"] if processing_fails else [b"1", b"2"]
    published = []

    def publish(exchange, routing_key, body, *, properties, mandatory):
        source.basic_ack.assert_not_called()
        publisher.confirm_delivery.assert_called_once_with()
        assert exchange == expected_exchange
        assert routing_key == ""
        assert mandatory
        assert properties.delivery_mode == DeliveryMode.Persistent.value
        published.append(body)
        if publish_error and body == expected_bodies[-1]:
            if publish_error is KeyboardInterrupt:
                raise KeyboardInterrupt
            raise publish_error([])

    publisher.basic_publish.side_effect = publish
    with (
        patch("rundetection.run_detection.ingest", side_effect=ingest_file),
        patch("rundetection.run_detection.InstrumentSpecification"),
        patch("rundetection.run_detection.get_channel", return_value=publisher) as get_publisher,
    ):
        if publish_error is None:
            process_messages(consumer, failure_consumer)
            source.basic_ack.assert_called_once_with(1)
        else:
            with pytest.raises(publish_error):
                process_messages(consumer, failure_consumer)
            source.basic_ack.assert_not_called()
            source.basic_nack.assert_not_called()

    assert published == expected_bodies
    get_publisher.assert_called_once_with(expected_exchange, expected_exchange)
    publisher.connection.close.assert_called_once_with()


@pytest.mark.parametrize("failure_publish_succeeds", [True, False])
def test_ack_waits_for_both_inputs(failure_publish_succeeds):
    """Only acknowledge the two inputs after the job request and failure message are confirmed."""
    ingress, retry, job_publisher, failure_publisher = (Mock() for _ in range(4))
    ingress.basic_get.return_value = (Mock(delivery_tag=1), None, b"/archive/new.nxs")
    retry.basic_get.return_value = (Mock(delivery_tag=2), None, b"/archive/retry.nxs")

    def ingest_file(path):
        if path == Path("/archive/retry.nxs"):
            raise RuntimeError
        request = Mock(run_number=1, will_reduce=True, additional_requests=[])
        request.to_json_string.return_value = "{}"
        return request

    def publish_failure(*args, **kwargs):
        job_publisher.basic_publish.assert_called_once()
        ingress.basic_ack.assert_not_called()
        retry.basic_ack.assert_not_called()
        if not failure_publish_succeeds:
            raise NackError([])

    failure_publisher.basic_publish.side_effect = publish_failure
    with (
        patch("rundetection.run_detection.ingest", side_effect=ingest_file),
        patch("rundetection.run_detection.InstrumentSpecification"),
        patch("rundetection.run_detection.get_channel", side_effect=[job_publisher, failure_publisher]),
    ):
        if failure_publish_succeeds:
            process_messages(ingress, retry)
            ingress.basic_ack.assert_called_once_with(1)
            retry.basic_ack.assert_called_once_with(2)
        else:
            with pytest.raises(NackError):
                process_messages(ingress, retry)
            ingress.basic_ack.assert_not_called()
            retry.basic_ack.assert_not_called()

    failure_publisher.basic_publish.assert_called_once()


@pytest.mark.parametrize("from_failure_queue", [False, True])
@patch("rundetection.run_detection.process_message", side_effect=InterruptedError)
def test_processing_interruption_requeues(mock_process, from_failure_queue):
    """Requeue interrupted deliveries from either input."""
    consumer, failure_consumer = Mock(), Mock()
    consumer.basic_get.return_value = (None, None, None)
    failure_consumer.basic_get.return_value = (None, None, None)
    source = failure_consumer if from_failure_queue else consumer
    source.basic_get.return_value = (Mock(delivery_tag=1), None, b"/archive/run.nxs")

    with pytest.raises(InterruptedError):
        process_messages(consumer, failure_consumer)

    mock_process.assert_called_once()
    source.basic_nack.assert_called_once_with(1, requeue=True)
    source.basic_ack.assert_not_called()


@pytest.mark.parametrize("processing_error", [None, ReductionMetadataError])
def test_ack_without_publication(processing_error):
    """A non-reducible ingress delivery can be acknowledged immediately."""
    consumer, failure_consumer = Mock(), Mock()
    consumer.basic_get.return_value = (Mock(delivery_tag=1), None, b"/archive/run.nxs")
    failure_consumer.basic_get.return_value = (None, None, None)

    with (
        patch("rundetection.run_detection.ingest", side_effect=processing_error) as ingest_file,
        patch("rundetection.run_detection.InstrumentSpecification"),
        patch("rundetection.run_detection.producer") as make_producer,
    ):
        ingest_file.return_value = Mock(will_reduce=False)
        process_messages(consumer, failure_consumer)

    make_producer.assert_not_called()
    consumer.basic_ack.assert_called_once_with(1)
    failure_consumer.basic_ack.assert_not_called()


def test_start_run_detection_reconnects_after_error():
    """Close both input connections before retrying the processing loop."""
    consumer, failure_consumer, next_consumer, next_failure_consumer = (Mock() for _ in range(4))

    def wait_to_retry(_seconds):
        consumer.connection.close.assert_called_once_with()
        failure_consumer.connection.close.assert_called_once_with()

    with (
        pytest.raises(KeyboardInterrupt),
        patch(
            "rundetection.run_detection.get_channel",
            side_effect=[consumer, failure_consumer, next_consumer, next_failure_consumer],
        ),
        patch("rundetection.run_detection.process_messages", side_effect=[RuntimeError, KeyboardInterrupt]) as process,
        patch("rundetection.run_detection.time.sleep", side_effect=wait_to_retry) as sleep,
    ):
        start_run_detection()

    assert process.call_args_list == [((consumer, failure_consumer), {}), ((next_consumer, next_failure_consumer), {})]
    sleep.assert_called_once_with(30)
    next_consumer.connection.close.assert_called_once_with()
    next_failure_consumer.connection.close.assert_called_once_with()


@patch("rundetection.run_detection.Path")
def test_verify_archive_access_accessible(mock_path, caplog):
    """
    Test logging when the archive is accessible
    :param mock_path: mock Path class
    :param caplog: log capture fixture
    :return: None.
    """
    mock_path.return_value.exists.return_value = True
    with caplog.at_level(logging.INFO):
        verify_archive_access()

        assert "The archive has been mounted correctly, and can be accessed." in caplog.messages


@patch("rundetection.run_detection.Path")
def test_verify_archive_access_not_accessible(mock_path, caplog):
    """
    Test logging when archive not accessible
    :param mock_path: Mock path class
    :param caplog: Log capture fixture
    :return: None.
    """
    mock_path.return_value.exists.return_value = False
    with caplog.at_level(logging.INFO):
        verify_archive_access()

        assert "The archive has not been mounted correctly, and cannot be accessed." in caplog.text


@patch("rundetection.run_detection.PlainCredentials")
@patch("rundetection.run_detection.ConnectionParameters")
@patch("rundetection.run_detection.BlockingConnection")
def test_get_channel(mock_blocking_connection, mock_connection_parameters, mock_plain_credentials):
    """Test channel is created and returned."""
    mock_channel = MagicMock()
    mock_blocking_connection.return_value.channel.return_value = mock_channel

    exchange_name = "test_exchange"
    queue_name = "test_queue"

    # Call function
    channel = get_channel(exchange_name, queue_name)

    # Assert
    mock_plain_credentials.assert_called_once_with(username="guest", password="guest")  # noqa: S106
    mock_connection_parameters.assert_called_once_with(
        "localhost", 5672, credentials=mock_plain_credentials.return_value
    )
    mock_blocking_connection.assert_called_once_with(mock_connection_parameters.return_value)

    mock_channel.exchange_declare.assert_called_once_with(exchange_name, exchange_type="direct", durable=True)
    mock_channel.queue_declare.assert_called_once_with(queue_name, durable=True, arguments={"x-queue-type": "quorum"})
    mock_channel.queue_bind.assert_called_once_with(queue_name, exchange_name, routing_key="")

    assert channel == mock_channel


@patch("rundetection.run_detection.start_run_detection", side_effect=InterruptedError)
@patch("rundetection.run_detection.build_enginx_run_number_cycle_map")
@patch("rundetection.run_detection.Heartbeat")
@patch("rundetection.run_detection.verify_archive_access")
def test_main_starts_and_stops(mock_verify, mock_heartbeat_cls, mock_build, mock_start):
    """Main should verify, start heartbeat, build mapping, run detection, and stop heartbeat in finally."""
    hb_instance = mock_heartbeat_cls.return_value
    with pytest.raises(InterruptedError):
        main()
    mock_verify.assert_called_once()
    hb_instance.start.assert_called_once()
    mock_build.assert_called_once()
    mock_start.assert_called_once()
    hb_instance.stop.assert_called_once()


if __name__ == "__main__":
    unittest.main()
