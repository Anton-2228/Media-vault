"""Сквозные сценарии сбоев загрузки (шаги 2.5в и 2.6): сервис доступа не работает, когда передача
файла закончилась; сервис обработки остановлен посреди задания; сервис обработки не работает в
момент отправки задания; сервис доступа упал сразу после перевода в «в обработке»; обертка
недоступна во время задания; хранилище недоступно во время задания.

После каждого сбоя операция без ручных действий приходит в «завершена», и каждый шаг записан
ровно один раз. Задание, которое сбой прервал или не дал отправить, доводит либо повторная
доставка из кафки (оффсет не подтвержден), либо повторная отправка периодической задачей сервиса
доступа. Загрузку, результат передачи которой не дошел, другая его задача находит по файлу во
временном хранилище. Периодическим задачам нужны короткие сроки, без них такие сценарии
пропускаются (`README.md`, «Короткие сроки»).
"""

import time
from collections.abc import Callable

import httpx2 as httpx
import pytest
from confluent_kafka import ConsumerGroupState
from confluent_kafka.admin import AdminClient
from conftest import (
    KAFKA_BOOTSTRAP_SERVERS,
    PROCESSING_URL,
    TIMEOUT,
    Compose,
    Events,
    Gateway,
    Wrapper,
)
from test_failures import create_upload
from test_upload import CONTENT, assert_stored, unique_source

# Группа консьюмеров заданий сервиса обработки, `PROCESSING_CONSUMER_GROUP`.
PROCESSING_GROUP = "processing"
STEPS = ["transfer_result", "move", "write_json", "index_entry"]


def wait_until(condition: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + TIMEOUT
    while not condition():
        assert time.monotonic() < deadline, f"не дождались: {what}"
        time.sleep(0.2)


def require_resend(compose: Compose) -> None:
    """Сценарий ждет повторной отправки задания, а по умолчанию она через час."""
    delay = float(compose.setting("access-worker", "ACCESS_JOB_RESULT_TIMEOUT") or 3600)
    if delay > TIMEOUT / 4:
        pytest.skip(f"повторная отправка задания через {delay:.0f} с: задайте короткие сроки")


def upload(gateway: Gateway, source: list[str]) -> str:
    """Id операции, файл которой передан. Результат передачи обертка сообщает до ответа, поэтому
    операция уже в «в обработке», а задание отправлено, если кафка его приняла."""
    operation_id, token = create_upload(gateway, source)
    assert gateway.upload(token, CONTENT).status_code == 204
    return operation_id


def step_types(wrapper: Wrapper, operation_id: str) -> list[str]:
    return [step["data"]["type"] for step in wrapper.steps(operation_id)]


def stopped_by_unavailability() -> float:
    """Задания обработки, которые сервис обработки прекратил из-за недоступности хранилища или
    обертки: счетчик с его `/metrics`, с нуля после каждого запуска сервиса."""
    prefix = 'processing_job_duration_seconds_count{job="process",outcome="storage_unavailable"} '
    for line in httpx.get(f"{PROCESSING_URL}/metrics").text.splitlines():
        if line.startswith(prefix):
            return float(line.removeprefix(prefix))
    return 0


def wait_for_job_taken() -> None:
    """Дождаться, пока сервис обработки получит партиции заданий, а с ними и ждущее задание."""
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})

    def assigned() -> bool:
        group = admin.describe_consumer_groups([PROCESSING_GROUP])[PROCESSING_GROUP].result()
        return group.state == ConsumerGroupState.STABLE and any(
            member.assignment.topic_partitions for member in group.members
        )

    wait_until(assigned, "партиции заданий назначены сервису обработки")
    # Неподтвержденное задание выбирается из брокера сразу после назначения: запас на это.
    time.sleep(1)


def assert_completed(
    gateway: Gateway, wrapper: Wrapper, events: Events, operation_id: str, source: list[str]
) -> None:
    assert gateway.wait_until_final(operation_id) == "completed"
    # Прерванное задание продолжено с первого незаписанного шага, а не начато заново.
    assert step_types(wrapper, operation_id) == STEPS
    assert_stored(gateway, wrapper, events, operation_id, source, "фото.jpg")


def test_access_down_when_transfer_ends(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Проверка токена прошла, сервис доступа упал, файл принят целиком. Обертка сообщает результат
    один раз, и он теряется. Сервис-пользователь получил успешный ответ, и загрузка завершается."""
    delay = float(compose.setting("access-worker", "ACCESS_OWNER_ACTION_DELAY") or 30)
    if delay > TIMEOUT / 4:
        pytest.skip(f"потерянный результат ищется через {delay:.0f} с: задайте короткие сроки")
    source = unique_source()
    operation_id, token = create_upload(gateway, source)
    check = gateway.check(token, CONTENT)
    assert check.status_code == 200
    # Именно падение: штатная остановка может длиться дольше короткого срока «загружается».
    compose.kill("access")

    assert gateway.send(check, CONTENT).status_code == 204
    compose.start("access")
    assert_completed(gateway, wrapper, events, operation_id, source)


def test_processing_stopped_mid_job(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Обертка заморожена, поэтому взятое задание висит на первом же запросе к ней. Сервис
    обработки останавливается, не подтвердив оффсет, и после запуска получает задание снова."""
    source = unique_source()
    compose.stop("processing")
    operation_id = upload(gateway, source)

    compose.pause("wrapper")
    compose.start("processing")
    wait_for_job_taken()
    compose.stop("processing")
    compose.unpause("wrapper")
    assert wrapper.operation(operation_id)["state"] == "processing"

    compose.start("processing")
    assert_completed(gateway, wrapper, events, operation_id, source)


def test_processing_down_when_job_sent(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Задание ждет в кафке, пока сервис обработки не запустится."""
    source = unique_source()
    compose.stop("processing")
    operation_id = upload(gateway, source)
    assert wrapper.operation(operation_id)["state"] == "processing"

    compose.start("processing")
    assert_completed(gateway, wrapper, events, operation_id, source)


def test_access_down_after_processing(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Сервис доступа упал сразу после перевода в «в обработке», задание не отправлено. Чтобы
    оно наверняка не ушло, кафка остановлена: сервис переводит операцию, а задание кафка не
    принимает. Пауза кафки не годится: запрос продьюсера уже лежит в сокете брокера, и после
    разморозки он запишет задание. Операцию доводит повторная отправка."""
    require_resend(compose)
    source = unique_source()
    compose.stop("kafka")
    operation_id = upload(gateway, source)
    assert wrapper.operation(operation_id)["state"] == "processing"
    compose.kill("access")

    compose.start("kafka")
    compose.start("access")
    assert_completed(gateway, wrapper, events, operation_id, source)


def test_wrapper_down_during_job(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Сервис обработки берет задание, когда обертка остановлена: он прекращает задание без
    перехода и результата, подтвердив оффсет. Операцию доводит повторная отправка."""
    require_resend(compose)
    source = unique_source()
    compose.stop("processing")
    operation_id = upload(gateway, source)

    compose.stop("wrapper")
    compose.start("processing")
    wait_until(lambda: stopped_by_unavailability() > 0, "задание прекращено без обертки")
    compose.start("wrapper")
    assert_completed(gateway, wrapper, events, operation_id, source)


def test_storage_down_during_job(
    gateway: Gateway, wrapper: Wrapper, events: Events, compose: Compose
) -> None:
    """Хранилище отказывает посреди задания: файл перемещен, а json не записать. Директория
    источника в `metadata/` закрыта на запись, и локальное хранилище отвечает на запись json
    ошибкой ОС, не связанной с запросом, — это недоступность хранилища, а не ошибка шага."""
    require_resend(compose)
    source = unique_source()
    # Команда идет от пользователя обертки: родительские директории — как у самой обертки.
    closed = "/storage/metadata/" + "/".join(source[:-1])
    compose.exec("wrapper", "mkdir", "-p", "-m", "555", closed)
    before = stopped_by_unavailability()
    operation_id = upload(gateway, source)

    wait_until(lambda: stopped_by_unavailability() > before, "задание прекращено")
    # Не ошибка шага: отката нет, записанный шаг перемещения остается.
    assert wrapper.operation(operation_id)["state"] == "processing"
    assert step_types(wrapper, operation_id) == STEPS[:2]

    compose.exec("wrapper", "chmod", "755", closed)
    assert_completed(gateway, wrapper, events, operation_id, source)
