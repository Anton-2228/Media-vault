"""Консьюмер заданий и продьюсер результатов против настоящего брокера кафки."""

import json
import socket
import threading
import time
import uuid
from collections.abc import Callable, Iterator

import confluent_kafka
import confluent_kafka.admin
import pytest
from conftest import RecordingProducer, add_upload, build_runner
from fake_wrapper import FakeWrapper
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from processing.consumer import MAX_WAITING, JobConsumer
from processing.jobs import JobRunner, Outcome
from processing.kafka import KafkaProducer

KAFKA_IMAGE = "apache/kafka:4.3.1"
MAX_MESSAGE_BYTES = 16 * 1024**2


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@pytest.fixture(scope="session")
def kafka() -> Iterator[str]:
    """Один брокер в режиме KRaft. Внутри контейнера он слушает тот же порт, что и снаружи:
    адрес, который брокер сообщает клиентам, годится и для него самого."""
    port = free_port()
    container = (
        DockerContainer(KAFKA_IMAGE)
        .with_bind_ports(port, port)
        .with_envs(
            KAFKA_NODE_ID="1",
            KAFKA_PROCESS_ROLES="broker,controller",
            KAFKA_LISTENERS=f"PLAINTEXT://:{port},CONTROLLER://:9093",
            KAFKA_ADVERTISED_LISTENERS=f"PLAINTEXT://127.0.0.1:{port}",
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER",
            KAFKA_CONTROLLER_QUORUM_VOTERS="1@localhost:9093",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="1",
            KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS="0",
        )
        .waiting_for(LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(120))
    )
    with container:
        yield f"127.0.0.1:{port}"


def read_topic(bootstrap: str, topic: str, quiet: float = 3.0) -> list[confluent_kafka.Message]:
    """Все сообщения топика: читает с начала, пока `quiet` секунд не приходит новых."""
    consumer = confluent_kafka.Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": str(uuid.uuid4()),
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    messages = []
    last = time.monotonic()
    try:
        while time.monotonic() - last < quiet or not messages:
            message = consumer.poll(0.5)
            if message is not None and message.error() is None:
                messages.append(message)
                last = time.monotonic()
            assert time.monotonic() - last < 60, "topic is empty"
    finally:
        consumer.close()
    return messages


def wait_for(condition: Callable[[], bool], timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met"
        time.sleep(0.1)


class RecordingRunner(JobRunner):
    """Запоминает число начатых заданий и исходы по порядку. С `exclusive` проверяет, что
    задания не идут одновременно: после отзыва партиции прерванное задание может еще идти
    рядом с новым."""

    def __init__(self, runner: JobRunner, exclusive: bool = True) -> None:
        self._runner = runner
        self._exclusive = exclusive
        self.started = 0
        self.outcomes: list[Outcome] = []
        self._running = threading.Lock()

    def run(self, operation_id: uuid.UUID, state: str, cancelled: threading.Event) -> Outcome:
        self.started += 1
        if self._exclusive:
            assert self._running.acquire(blocking=False), "jobs of one partition overlap"
        try:
            outcome = self._runner.run(operation_id, state, cancelled)
        finally:
            if self._exclusive:
                self._running.release()
        self.outcomes.append(outcome)
        return outcome


def send_jobs(bootstrap: str, topic: str, operation_id: str, count: int) -> None:
    producer = KafkaProducer(bootstrap, MAX_MESSAGE_BYTES)
    try:
        job = {"format_version": 1, "operation_id": operation_id, "state": "processing"}
        for _ in range(count):
            producer.send(topic, uuid.UUID(operation_id), job)
    finally:
        producer.close()


def test_jobs_run_one_at_a_time_and_offsets_are_committed(kafka: str):
    jobs_topic, results_topic = f"jobs-{uuid.uuid4()}", f"results-{uuid.uuid4()}"
    group = f"processing-{uuid.uuid4()}"
    wrapper = FakeWrapper()
    operation_id = add_upload(wrapper)
    # Медленная обертка: второе задание той же операции приходит, пока идет первое.
    wrapper.after = lambda method, path: time.sleep(0.05)
    # Второе задание — повтор первого: оно ждет подтверждения первого и отбрасывается.
    send_jobs(kafka, jobs_topic, operation_id, 2)

    def consumer(runner: JobRunner) -> JobConsumer:
        return JobConsumer(
            runner,
            bootstrap_servers=kafka,
            group=group,
            topic=jobs_topic,
            max_message_bytes=MAX_MESSAGE_BYTES,
            workers=2,
        )

    results = KafkaProducer(kafka, MAX_MESSAGE_BYTES)
    runner = RecordingRunner(build_runner(wrapper, results))
    runner._runner._results_topic = results_topic
    first = consumer(runner)
    first.start()
    try:
        wait_for(lambda: len(runner.outcomes) == 2)
    finally:
        first.stop()
    assert runner.outcomes == [Outcome.PROCESSED, Outcome.STALE]

    [result] = read_topic(kafka, results_topic)
    assert result.key() == operation_id.encode()
    assert json.loads(result.value()) == {
        "format_version": 1,
        "operation_id": operation_id,
        "state": "processed",
    }

    # Оффсеты подтверждены: новый экземпляр группы получает только новое задание.
    send_jobs(kafka, jobs_topic, operation_id, 1)
    again = RecordingRunner(build_runner(wrapper, results))
    second = consumer(again)
    second.start()
    try:
        wait_for(lambda: len(again.outcomes) == 1)
        time.sleep(3)
    finally:
        second.stop()
        results.close()
    assert again.outcomes == [Outcome.STALE]


class ListingRunner(JobRunner):
    """Запоминает задания по порядку; первое держит, пока тест не отпустит его."""

    def __init__(self) -> None:
        self.operations: list[uuid.UUID] = []
        self.release = threading.Event()

    def run(self, operation_id: uuid.UUID, state: str, cancelled: threading.Event) -> Outcome:
        self.operations.append(operation_id)
        self.release.wait(60)
        return Outcome.PROCESSED


def committed_offset(kafka: str, group: str, topic: str) -> int:
    reader = confluent_kafka.Consumer({"bootstrap.servers": kafka, "group.id": group})
    try:
        [partition] = reader.committed([confluent_kafka.TopicPartition(topic, 0)], timeout=10)
        return partition.offset
    finally:
        reader.close()


def test_long_queue_is_processed_in_order_and_without_idling(kafka: str):
    """Очередь в несколько буферов: пока первое задание идет, в памяти не больше одного буфера,
    затем все задания выполняются по порядку и без потерь. Пауза партиции на каждое задание
    стоила 0,4-0,9 с, то есть минуты на всю очередь."""
    jobs_topic, group = f"jobs-{uuid.uuid4()}", f"processing-{uuid.uuid4()}"
    operations = [uuid.uuid4() for _ in range(3 * MAX_WAITING)]
    producer = KafkaProducer(kafka, MAX_MESSAGE_BYTES)
    for operation_id in operations:
        job = {"format_version": 1, "operation_id": str(operation_id), "state": "processing"}
        producer.send(jobs_topic, operation_id, job)
    producer.close()

    runner = ListingRunner()
    consumer = build_consumer(kafka, runner, group, jobs_topic)
    consumer.start()
    try:
        wait_for(lambda: consumer._partitions.get(0) is not None)
        wait_for(lambda: consumer._partitions[0].paused)
        time.sleep(2)
        assert len(consumer._partitions[0].waiting) == MAX_WAITING
        assert len(runner.operations) == 1
        started = time.monotonic()
        runner.release.set()
        wait_for(lambda: len(runner.operations) == len(operations))
        assert time.monotonic() - started < 30
    finally:
        runner.release.set()
        consumer.stop()
    assert runner.operations == operations
    assert committed_offset(kafka, group, jobs_topic) == len(operations)


def create_topic(kafka: str, topic: str) -> None:
    """Пока топика нет, консьюмер в группу не входит. Обычно топик создает первая отправка."""
    admin = confluent_kafka.admin.AdminClient({"bootstrap.servers": kafka})
    admin.create_topics([confluent_kafka.admin.NewTopic(topic, 1, 1)])[topic].result()


def build_consumer(kafka: str, runner: JobRunner, group: str, topic: str) -> JobConsumer:
    # Два воркера: прерванное задание держит один, пока повтор идет во втором.
    return JobConsumer(
        runner,
        bootstrap_servers=kafka,
        group=group,
        topic=topic,
        max_message_bytes=MAX_MESSAGE_BYTES,
        workers=2,
    )


def held_upload() -> tuple[FakeWrapper, str, threading.Event, threading.Event]:
    """Загрузка, первое задание которой останавливается сразу после перемещения файла, до
    записи шага, пока тест не отпустит его событием `release`."""
    wrapper = FakeWrapper()
    operation_id = add_upload(wrapper)
    moved, release = threading.Event(), threading.Event()

    def hold_first_move(method: str, path: str) -> None:
        if path.endswith("/files/move") and not moved.is_set():
            moved.set()
            release.wait(60)

    wrapper.after = hold_first_move
    return wrapper, operation_id, moved, release


def assert_processed_once(wrapper: FakeWrapper, operation_id: str, producer: RecordingProducer):
    assert wrapper.operations[operation_id]["state"] == "processed"
    assert [step["data"]["type"] for step in wrapper.steps[operation_id]] == [
        "transfer_result",
        "move",
        "write_json",
        "index_entry",
    ]
    assert [message["state"] for _, _, message in producer.messages] == ["processed"]


def test_revoked_job_is_redone_when_the_partition_comes_back(kafka: str):
    """Перебалансировка (eager) отзывает партицию посреди задания и назначает ее тому же
    экземпляру. Прерванное задание не пишет шаг, а все неподтвержденные сообщения, и оно, и
    ждавшие в буфере, приходят снова, хотя до отзыва партиция стояла на паузе."""
    jobs_topic, group = f"jobs-{uuid.uuid4()}", f"processing-{uuid.uuid4()}"
    other_topic = f"other-{uuid.uuid4()}"
    create_topic(kafka, other_topic)
    wrapper, operation_id, moved, release = held_upload()
    producer = RecordingProducer()
    runner = RecordingRunner(build_runner(wrapper, producer), exclusive=False)
    # Буфер полон, и еще столько же сообщений осталось у брокера.
    count = 2 * MAX_WAITING
    send_jobs(kafka, jobs_topic, operation_id, count)
    consumer = build_consumer(kafka, runner, group, jobs_topic)
    # Участник той же группы с другим топиком: его вход перебалансирует группу, а партиция
    # заданий возвращается единственному подписчику.
    other = confluent_kafka.Consumer({"bootstrap.servers": kafka, "group.id": group})
    consumer.start()
    try:
        assert moved.wait(60)
        wait_for(lambda: consumer._partitions[0].paused)
        other.subscribe([other_topic])

        def redone() -> bool:
            other.poll(0.2)
            return wrapper.operations[operation_id]["state"] == "processed"

        wait_for(redone)
        release.set()
        wait_for(lambda: len(runner.outcomes) == count + 1)
    finally:
        release.set()
        consumer.stop()
        other.close()

    assert runner.started == count + 1
    assert runner.outcomes.count(Outcome.REVOKED) == 1
    assert runner.outcomes.count(Outcome.PROCESSED) == 1
    assert_processed_once(wrapper, operation_id, producer)


def group_members(kafka: str, group: str) -> int:
    admin = confluent_kafka.admin.AdminClient({"bootstrap.servers": kafka})
    description = admin.describe_consumer_groups([group])[group].result()
    stable = description.state == confluent_kafka.ConsumerGroupState.STABLE
    return len(description.members) if stable else 0


def test_job_moves_to_another_instance_when_its_owner_leaves(kafka: str):
    """Экземпляр останавливается посреди задания (выкатка новой версии): партиция переходит
    ко второму, он продолжает с первого незаписанного шага."""
    jobs_topic, group = f"jobs-{uuid.uuid4()}", f"processing-{uuid.uuid4()}"
    # Одна партиция: задание достается одному экземпляру, а второй ждет.
    create_topic(kafka, jobs_topic)
    wrapper, operation_id, moved, release = held_upload()
    producer = RecordingProducer()
    runners = [RecordingRunner(build_runner(wrapper, producer), exclusive=False) for _ in range(2)]
    consumers = [build_consumer(kafka, runner, group, jobs_topic) for runner in runners]
    for consumer in consumers:
        consumer.start()
    try:
        wait_for(lambda: group_members(kafka, group) == 2)
        send_jobs(kafka, jobs_topic, operation_id, 1)
        assert moved.wait(60)
        [owner] = [index for index, runner in enumerate(runners) if runner.started]
        # Остановка ждет прерванное задание, поэтому идет в своем потоке.
        stopping = threading.Thread(target=consumers[owner].stop)
        stopping.start()
        wait_for(lambda: wrapper.operations[operation_id]["state"] == "processed")
        release.set()
        stopping.join(60)
        assert not stopping.is_alive()
    finally:
        release.set()
        for consumer in consumers:
            consumer.stop()

    assert runners[owner].outcomes == [Outcome.REVOKED]
    assert runners[1 - owner].outcomes == [Outcome.PROCESSED]
    assert_processed_once(wrapper, operation_id, producer)


def test_job_arriving_during_index_rebuild_runs_after_rebuild_finishes(kafka: str):
    """Пока идет построение индекса (`rebuilding=True`), задания из кафки не берутся; после
    снятия признака пришедшее задание выполняется."""
    jobs_topic, group = f"jobs-{uuid.uuid4()}", f"processing-{uuid.uuid4()}"
    wrapper = FakeWrapper()
    operation_id = add_upload(wrapper)
    producer = RecordingProducer()
    runner = RecordingRunner(build_runner(wrapper, producer))
    rebuilding = threading.Event()
    rebuilding.set()
    send_jobs(kafka, jobs_topic, operation_id, 1)

    consumer = JobConsumer(
        runner,
        bootstrap_servers=kafka,
        group=group,
        topic=jobs_topic,
        max_message_bytes=MAX_MESSAGE_BYTES,
        workers=2,
        is_rebuilding=rebuilding.is_set,
        rebuilding_check_interval=0.1,
    )
    consumer.start()
    try:
        wait_for(lambda: consumer._partitions.get(0) is not None)
        time.sleep(1.5)
        assert runner.started == 0
        rebuilding.clear()
        wait_for(lambda: len(runner.outcomes) == 1)
    finally:
        consumer.stop()

    assert runner.outcomes == [Outcome.PROCESSED]
    assert_processed_once(wrapper, operation_id, producer)
