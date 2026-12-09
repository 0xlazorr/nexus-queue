import asyncio
from enum import Enum
import signal
import time
from typing import Callable, Dict, List, Optional
from nexus.broker import RedisBroker
from nexus.models import TaskDefinition, TaskPriority, TaskResult, TaskStatus
from nexus.retry import calculate_backoff

class WorkerState(str, Enum):
    """Explicit lifecycle state machine for Nexus workers."""
    STOPPED = "stopped"
    STARTING = "starting"
    RUNNING = "running"
    DRAINING = "draining"


WORKER_TRANSITIONS: Dict[WorkerState, set[WorkerState]] = {
    WorkerState.STOPPED: {WorkerState.STARTING},
    WorkerState.STARTING: {WorkerState.RUNNING, WorkerState.DRAINING, WorkerState.STOPPED},
    WorkerState.RUNNING: {WorkerState.DRAINING},
    WorkerState.DRAINING: {WorkerState.STOPPED},
}


class NexusWorker:
    def __init__(
        self,
        broker: RedisBroker,
        concurrency: int = 4,
        priorities: Optional[List[TaskPriority]] = None,
        registry: Optional[Dict[str, Callable]] = None,
    ):
        if concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        self.broker = broker
        self.concurrency = concurrency
        self.priorities = priorities or [TaskPriority.HIGH, TaskPriority.DEFAULT, TaskPriority.LOW]
        self.registry = registry or {}
        self.semaphore = asyncio.Semaphore(concurrency)
        self.state = WorkerState.STOPPED
        self._tasks: set[asyncio.Task] = set()
        self._stop_task: Optional[asyncio.Task] = None

    def transition_to(self, new_state: WorkerState) -> None:
        """Validates and enforces explicit worker lifecycle transitions."""
        target = WorkerState(new_state)
        if target not in WORKER_TRANSITIONS.get(self.state, set()):
            raise ValueError(f"Illegal worker transition from {self.state.value} to {target.value}")
        self.state = target

    @property
    def running(self) -> bool:
        """Backward-compatibility property for running check."""
        return self.state == WorkerState.RUNNING

    def register(self, name: str, fn: Callable):
        self.registry[name] = fn

    def _schedule_stop(self) -> None:
        if self._stop_task is None or self._stop_task.done():
            self._stop_task = asyncio.create_task(self.stop())

    async def start(self):
        if self.state != WorkerState.STOPPED:
            return
        self.transition_to(WorkerState.STARTING)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._schedule_stop)
            except NotImplementedError:
                pass  # Windows support

        self.transition_to(WorkerState.RUNNING)
        print(f"NexusWorker started (concurrency={self.concurrency}, queues={[p.value for p in self.priorities]})")

        poll_error_attempt = 0
        while self.state == WorkerState.RUNNING:
            await self.semaphore.acquire()
            if self.state != WorkerState.RUNNING:
                self.semaphore.release()
                break

            try:
                task = await self.broker.fetch_next(self.priorities)
                poll_error_attempt = 0
            except Exception as exc:
                self.semaphore.release()
                poll_error_attempt += 1
                delay = calculate_backoff(poll_error_attempt, base_seconds=0.5, max_seconds=10.0)
                print(f"Broker fetch error: {exc}. Retrying in {delay:.1f}s")
                await asyncio.sleep(delay)
                continue

            if not task:
                self.semaphore.release()
                await asyncio.sleep(0.1)
                continue

            t = asyncio.create_task(self._execute_wrapper(task))
            self._tasks.add(t)
            t.add_done_callback(self._tasks.discard)

    async def _execute_wrapper(self, task: TaskDefinition):
        try:
            task.transition_to(TaskStatus.RUNNING)
            fn = self.registry.get(task.name)
            if not fn:
                raise ValueError(f"Task '{task.name}' not registered on worker")

            start_t = time.time()
            if asyncio.iscoroutinefunction(fn):
                res = await asyncio.wait_for(fn(*task.args, **task.kwargs), timeout=task.timeout_seconds)
            else:
                res = await asyncio.wait_for(
                    asyncio.to_thread(fn, *task.args, **task.kwargs),
                    timeout=task.timeout_seconds,
                )

            elapsed = time.time() - start_t
            result = TaskResult(
                task_id=task.id,
                status=TaskStatus.COMPLETED,
                result=res,
                execution_time_seconds=elapsed,
            )
            await self.broker.mark_completed(result)
            task.transition_to(TaskStatus.COMPLETED)
            print(f"[{task.id[:8]}] {task.name} completed in {elapsed:.3f}s")

        except Exception as exc:
            print(f"[{task.id[:8]}] {task.name} failed: {exc}")
            if task.status != TaskStatus.RUNNING:
                return
            try:
                if task.retry_count < task.max_retries:
                    task.retry_count += 1
                    delay = calculate_backoff(task.retry_count)
                    task.execute_at = time.time() + delay
                    task.transition_to(TaskStatus.RETRYING)
                    task.transition_to(TaskStatus.PENDING)
                    print(f"Retrying [{task.id[:8]}] attempt {task.retry_count}/{task.max_retries} in {delay:.1f}s")
                    await self.broker.enqueue(task)
                else:
                    print(f"Exhausted retries for [{task.id[:8]}]. Moving to Dead Letter Queue.")
                    task.transition_to(TaskStatus.DEAD_LETTER)
                    await self.broker.mark_dead_letter(task, str(exc))
            except Exception as broker_exc:
                print(f"[{task.id[:8]}] failed to persist failure state: {broker_exc}")
        finally:
            self.semaphore.release()

    async def stop(self):
        if self.state in (WorkerState.DRAINING, WorkerState.STOPPED):
            return
        print("\nGracefully shutting down worker...")
        self.transition_to(WorkerState.DRAINING)
        if self._tasks:
            await asyncio.gather(*list(self._tasks), return_exceptions=True)
        await self.broker.close()
        self.transition_to(WorkerState.STOPPED)
        print("Worker stopped cleanly.")
