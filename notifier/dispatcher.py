import asyncio
import inspect
from dataclasses import dataclass

from notifier.metrics import Metrics
from notifier.models import ClientCallback, StateChangeEvent, now_ns
from notifier.subscriptions import SubscriptionRegistry


@dataclass
class _SubscriberRuntime:
    name: str
    callback: ClientCallback
    queue: asyncio.Queue[StateChangeEvent]
    task: asyncio.Task | None = None


class Dispatcher:
    def __init__(
        self,
        registry: SubscriptionRegistry,
        metrics: Metrics,
        *,
        queue_size: int,
        router_workers: int,
        per_subscriber_queue_size: int,
        subscriber_batch_size: int,
        subscriber_batch_timeout_ms: int,
    ) -> None:
        self.registry = registry
        self.metrics = metrics
        self.queue: asyncio.Queue[StateChangeEvent] = asyncio.Queue(maxsize=queue_size)
        self.router_workers = router_workers
        self.per_subscriber_queue_size = per_subscriber_queue_size
        self.subscriber_batch_size = subscriber_batch_size
        self.subscriber_batch_timeout = subscriber_batch_timeout_ms / 1000
        self._subscriber_runtimes: dict[str, _SubscriberRuntime] = {}
        self._tasks: list[asyncio.Task] = []
        self._running = False

    async def start(self) -> None:
        if self._running:
            return

        self._running = True

        for index in range(self.router_workers):
            task = asyncio.create_task(self._route_loop(), name=f"route-worker-{index}")
            self._tasks.append(task)

    async def stop(self) -> None:
        self._running = False

        for task in self._tasks:
            task.cancel()

        for runtime in self._subscriber_runtimes.values():
            if runtime.task is not None:
                runtime.task.cancel()

        await asyncio.gather(*self._tasks, return_exceptions=True)
        await asyncio.gather(
            *(runtime.task for runtime in self._subscriber_runtimes.values() if runtime.task),
            return_exceptions=True,
        )
        self._tasks.clear()
        self._subscriber_runtimes.clear()

    async def publish(self, event: StateChangeEvent) -> None:
        try:
            self.queue.put_nowait(event)
            self.metrics.record_event()
        except asyncio.QueueFull:
            self.metrics.record_drop()

    async def wait_until_idle(self) -> None:
        await self.queue.join()
        await asyncio.gather(
            *(runtime.queue.join() for runtime in self._subscriber_runtimes.values()),
            return_exceptions=False,
        )

    async def _route_loop(self) -> None:
        while self._running:
            event = await self.queue.get()

            try:
                for sub in self.registry.match(event):
                    runtime = self._ensure_subscriber_runtime(sub.id, sub.name, sub.callback)

                    try:
                        runtime.queue.put_nowait(event)
                        self.metrics.record_attempt()
                    except asyncio.QueueFull:
                        self.metrics.record_drop(sub.name)
            finally:
                self.queue.task_done()

    def _ensure_subscriber_runtime(
        self,
        subscriber_id: str,
        subscriber_name: str,
        callback: ClientCallback,
    ) -> _SubscriberRuntime:
        runtime = self._subscriber_runtimes.get(subscriber_id)

        if runtime is not None:
            return runtime

        queue: asyncio.Queue[StateChangeEvent] = asyncio.Queue(
            maxsize=self.per_subscriber_queue_size
        )
        runtime = _SubscriberRuntime(name=subscriber_name, callback=callback, queue=queue)
        runtime.task = asyncio.create_task(
            self._subscriber_worker(subscriber_id, runtime),
            name=f"subscriber-worker-{subscriber_id}",
        )
        self._subscriber_runtimes[subscriber_id] = runtime
        return runtime

    async def _subscriber_worker(
        self,
        subscriber_id: str,
        runtime: _SubscriberRuntime,
    ) -> None:
        while self._running:
            first_event = await runtime.queue.get()
            batch = [first_event]

            deadline = asyncio.get_running_loop().time() + self.subscriber_batch_timeout

            while len(batch) < self.subscriber_batch_size:
                timeout = deadline - asyncio.get_running_loop().time()

                if timeout <= 0:
                    break

                try:
                    event = await asyncio.wait_for(runtime.queue.get(), timeout=timeout)
                except asyncio.TimeoutError:
                    break

                batch.append(event)

            try:
                result = runtime.callback(batch)

                if inspect.isawaitable(result):
                    await result

                finished_at_ns = now_ns()
                for event in batch:
                    latency_ms = (finished_at_ns - event.detected_at_ns) / 1_000_000
                    self.metrics.record_success(latency_ms)
            except Exception:
                self.metrics.record_failure(len(batch))
            finally:
                for _ in batch:
                    runtime.queue.task_done()
