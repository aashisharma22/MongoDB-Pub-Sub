import asyncio
import signal

from notifier.config import Config
from notifier.dispatcher import Dispatcher
from notifier.metrics import Metrics
from notifier.mock_clients import make_mock_client, make_slow_client
from notifier.models import State
from notifier.mongo_poller import MongoTransitionLogPoller, get_database
from notifier.subscriptions import SubscriptionRegistry


async def print_metrics(metrics: Metrics) -> None:
    while True:
        await asyncio.sleep(5)
        print("[metrics]", metrics.snapshot())


async def main() -> None:
    config = Config.from_env()
    metrics = Metrics()
    registry = SubscriptionRegistry()

    registry.subscribe(
        make_mock_client("all-changes", print_events=config.print_client_events),
        name="all-changes",
        any_state_change=True,
    )
    registry.subscribe(
        make_mock_client("pending-to-uploaded", print_events=config.print_client_events),
        name="pending-to-uploaded",
        from_state=State.PENDING.value,
        to_state=State.UPLOADED.value,
    )
    registry.subscribe(
        make_mock_client("completed-listener", print_events=config.print_client_events),
        name="completed-listener",
        to_state=State.COMPLETED.value,
    )
    if config.enable_slow_client:
        for index in range(config.slow_client_count):
            client_name = f"slow-client-{index}"
            registry.subscribe(
                make_slow_client(
                    client_name,
                    print_events=config.print_client_events,
                    delay_ms=config.slow_client_delay_ms,
                ),
                name=client_name,
                from_state=State.VERIFIED.value,
                to_state=State.PROCESSING.value,
            )
    for index in range(config.subscriber_group_size):
        registry.subscribe(
            make_mock_client(
                f"any-change-{index}",
                print_events=config.print_client_events,
            ),
            name=f"any-change-{index}",
            any_state_change=True,
        )
    for index in range(config.subscriber_group_size):
        registry.subscribe(
            make_mock_client(
                f"pending-uploaded-{index}",
                print_events=config.print_client_events,
            ),
            name=f"pending-uploaded-{index}",
            from_state=State.PENDING.value,
            to_state=State.UPLOADED.value,
        )
    for index in range(config.subscriber_group_size):
        registry.subscribe(
            make_mock_client(
                f"uploaded-verified-{index}",
                print_events=config.print_client_events,
            ),
            name=f"uploaded-verified-{index}",
            from_state=State.UPLOADED.value,
            to_state=State.VERIFIED.value,
        )
    for index in range(config.subscriber_group_size):
        registry.subscribe(
            make_mock_client(
                f"verified-processing-{index}",
                print_events=config.print_client_events,
            ),
            name=f"verified-processing-{index}",
            from_state=State.VERIFIED.value,
            to_state=State.PROCESSING.value,
        )
    for index in range(config.subscriber_group_size):
        registry.subscribe(
            make_mock_client(
                f"completed-{index}",
                print_events=config.print_client_events,
            ),
            name=f"completed-{index}",
            to_state=State.COMPLETED.value,
        )

    dispatcher = Dispatcher(
        registry,
        metrics,
        queue_size=config.dispatcher_queue_size,
        router_workers=config.router_workers,
        per_subscriber_queue_size=config.per_subscriber_queue_size,
        subscriber_batch_size=config.subscriber_batch_size,
        subscriber_batch_timeout_ms=config.subscriber_batch_timeout_ms,
    )

    database = await get_database(
        config.mongo_uri,
        config.mongo_db,
    )

    poller = MongoTransitionLogPoller(
        database[config.mongo_transition_log_collection],
        dispatcher,
        poll_interval_ms=config.poll_interval_ms,
        poll_batch_size=config.poll_batch_size,
    )

    stop_event = asyncio.Event()

    def request_shutdown() -> None:
        stop_event.set()

    try:
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGINT, request_shutdown)
        loop.add_signal_handler(signal.SIGTERM, request_shutdown)
    except NotImplementedError:
        pass

    await dispatcher.start()

    poller_task = asyncio.create_task(poller.start(), name="mongo-poller")
    metrics_task = asyncio.create_task(print_metrics(metrics), name="metrics-printer")

    print("Notifier running. Press Ctrl+C to stop.")

    try:
        await stop_event.wait()
    except KeyboardInterrupt:
        pass
    finally:
        await poller.stop()
        await dispatcher.stop()

        poller_task.cancel()
        metrics_task.cancel()

        await asyncio.gather(poller_task, metrics_task, return_exceptions=True)

        print("Final metrics:", metrics.snapshot())


if __name__ == "__main__":
    asyncio.run(main())
