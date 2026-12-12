import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

# За одну попытку запросы могут и не пересечься, поэтому тест гонки повторяется.
ATTEMPTS = range(10)


def race[T](*calls: Callable[[], T]) -> list[T]:
    """Запустить вызовы одновременно, каждый в своем потоке, и вернуть их результаты."""
    barrier = threading.Barrier(len(calls))

    def run(call: Callable[[], T]) -> T:
        barrier.wait()
        return call()

    with ThreadPoolExecutor(len(calls)) as pool:
        futures = [pool.submit(run, call) for call in calls]
        return [future.result() for future in futures]
