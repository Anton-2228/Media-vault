"""Фоновые задачи сервиса доступа: приложение Celery и его периодические задачи.

Правила — раздел «ФОНОВЫЕ ЗАДАЧИ» спецификации. Задача берет из базы знаний порцию того, что
требует действия, и выполняет его примитивом обертки с compare-and-set, поэтому повторный или
одновременный запуск ничего не ломает. Сообщение кафки только ускоряет переход, гарантирует его
задача (раздел «ОПЕРАЦИИ», «Сообщение в кафке не гарантирует переход»).
"""

import logging
from collections.abc import Callable

from celery import Celery

from access.metrics import (
    JOBS_STUCK,
    OPERATIONS_PICKED_UP,
    OPERATIONS_ROLLING_BACK,
    TRASH_UNCLEANED,
)
from access.owner import OwnerActions
from access.settings import Settings
from access.wrapper_client import (
    Batch,
    Operation,
    OperationState,
    OperationType,
    WrapperClient,
    WrapperRefusedError,
)

logger = logging.getLogger(__name__)

# Своя очередь в общем Redis: задачи сервиса не видны другим сервисам.
QUEUE = "access"

# Изменяющие операции: по крайнему сроку они откатываются.
_MUTATING_TYPES = [
    OperationType.UPLOAD,
    OperationType.REPLACE,
    OperationType.METADATA_CHANGE,
    OperationType.DELETE,
]
# Чтения, которые выполняются внутри запроса: по крайнему сроку они переводятся в «ошибка».
_SYNCHRONOUS_READS = [OperationType.METADATA_QUERY, OperationType.SOURCE_LISTING]

# Состояния, в которых сервис доступа ждет только себя (раздел «ОПЕРАЦИИ», таймауты, пункт 4).
_OWNER_STATES = [
    OperationState.PROCESSED,
    OperationState.PROCESSING_FAILED,
    OperationState.STEPS_ROLLED_BACK,
]


def _each(batch: Batch, action: Callable[[Operation], None]) -> None:
    """Действие над каждой операцией порции отдельно: ошибка на одной не останавливает
    остальные, операцию возьмет следующий запуск."""
    for operation in batch.operations:
        context = {"operation_id": operation.id, "client_id": operation.client_id}
        try:
            action(operation)
        except WrapperRefusedError as refusal:
            logger.info(
                "operation moved on concurrently", extra=context | {"reason": refusal.reason}
            )
        except Exception:
            logger.exception("periodic action failed", extra=context)


def create_celery(settings: Settings) -> Celery:
    """Приложение с настройками и расписанием. Этого достаточно beat: задачи выполняет воркер,
    и регистрирует их только он (`register_tasks`)."""
    app = Celery("access", broker=settings.redis_url, set_as_current=False)
    every = settings.operations_check_interval
    app.conf.update(
        task_default_queue=QUEUE,
        # Подтверждение после выполнения: задачу, прерванную падением воркера, брокер выдаст снова.
        task_acks_late=True,
        # Результаты задач никто не читает.
        task_ignore_result=True,
        # Воркер стартует и без Redis и ждет его, как требуют правила автономности.
        broker_connection_retry_on_startup=True,
        # Потоки, а не процессы: продьюсер кафки не переживает fork, а счетчики задач должны
        # жить в процессе, который отдает метрики. Задачи ждут сеть, а не процессор.
        worker_pool="threads",
        beat_schedule={
            "delete-expired-operation-ids": {
                "task": "access.delete_expired_operation_ids",
                "schedule": settings.expired_ids_cleanup_interval,
            },
            "handle-expired": {"task": "access.handle_expired", "schedule": every},
            "act-for-lost-results": {"task": "access.act_for_lost_results", "schedule": every},
            "resend-jobs": {"task": "access.resend_jobs", "schedule": every},
            "clean-leftovers": {
                "task": "access.clean_leftovers",
                "schedule": settings.leftovers_cleanup_interval,
            },
        },
    )
    return app


def register_tasks(
    app: Celery, settings: Settings, wrapper: WrapperClient, owner: OwnerActions
) -> None:
    # Задачи не общие: иначе замыкание с клиентом обертки попало бы во все приложения Celery.
    @app.task(name="access.delete_expired_operation_ids", shared=False)
    def delete_expired_operation_ids() -> None:
        deleted = wrapper.delete_expired_operation_ids()
        logger.info("expired operation ids deleted", extra={"deleted": deleted})

    @app.task(name="access.handle_expired", shared=False)
    def handle_expired() -> None:
        """Задача крайних сроков: изменяющие операции с истекшим сроком в «создана» и
        «загружается» откатываются, кроме загрузок с целиком принятым файлом, скачивания в
        «создана» завершаются, чтения внутри запроса в «создана» переводятся в «ошибка»."""
        expired = wrapper.select(
            [OperationState.CREATED, OperationState.UPLOADING],
            types=_MUTATING_TYPES,
            deadline_passed=True,
        )
        _each(expired, owner.expire)
        downloads = wrapper.select(
            [OperationState.CREATED], types=[OperationType.DOWNLOAD], deadline_passed=True
        )
        _each(downloads, owner.expire_download)

        def fail(operation: Operation) -> None:
            # Запрос, который ее вел, оборвался: сервис доступа упал или не смог перевести ее.
            logger.warning(
                "read operation expired",
                extra={"operation_id": operation.id, "client_id": operation.client_id},
            )
            wrapper.transition(operation, OperationState.FAILED)

        reads = wrapper.select(
            [OperationState.CREATED], types=_SYNCHRONOUS_READS, deadline_passed=True
        )
        _each(reads, fail)

    @app.task(name="access.act_for_lost_results", shared=False)
    def act_for_lost_results() -> None:
        """Операции, которые ждут действия владельца дольше срока: не дошел результат задания из
        кафки или результат передачи от обертки."""

        def act(operation: Operation) -> None:
            OPERATIONS_PICKED_UP.labels(operation.state).inc()
            logger.warning(
                "no result from kafka, owner action taken by the periodic task",
                extra={"operation_id": operation.id, "client_id": operation.client_id},
            )
            owner.act(operation)

        _each(wrapper.select(_OWNER_STATES, in_state_for=settings.owner_action_delay), act)
        uploading = wrapper.select(
            [OperationState.UPLOADING], in_state_for=settings.owner_action_delay
        )
        _each(uploading, owner.finish_lost_transfer)

    @app.task(name="access.resend_jobs", shared=False)
    def resend_jobs() -> None:
        """Задания без результата дольше ожидаемого, откаты после ошибки шага и неподтвержденные
        очистки корзины: по времени следующей попытки, а до первого повтора — по времени в
        состоянии."""
        stuck = wrapper.select(
            [OperationState.PROCESSING, OperationState.ROLLING_BACK],
            attempt_due_after=settings.job_result_timeout,
        )
        JOBS_STUCK.set(stuck.total)
        _each(stuck, owner.resend_job)
        uncleaned = wrapper.select(
            [OperationState.COMPLETED],
            trash_cleaned=False,
            attempt_due_after=settings.job_result_timeout,
        )
        TRASH_UNCLEANED.set(uncleaned.total)
        _each(uncleaned, owner.resend_job)
        OPERATIONS_ROLLING_BACK.set(wrapper.select([OperationState.ROLLING_BACK], limit=1).total)

    @app.task(name="access.clean_leftovers", shared=False)
    def clean_leftovers() -> None:
        """Остатки прерванных передач (раздел «ОПЕРАЦИИ», результат передачи): недописанные
        файлы старше максимальной длительности передачи и временные файлы операций в конечном
        состоянии. Повтор ничего не ломает."""
        cleaned = wrapper.clean_leftovers(settings.max_transfer_duration)
        logger.info("leftovers of interrupted transfers deleted", extra=cleaned.model_dump())
