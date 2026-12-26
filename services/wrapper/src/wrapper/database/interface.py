from abc import ABC, abstractmethod
from collections.abc import Collection, Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

from wrapper.database.dto import (
    DownloadStart,
    FileName,
    HistoryEntryDTO,
    IndexEntryDTO,
    IndexPage,
    IndexSearch,
    IndexStatusDTO,
    IssuedIdDTO,
    OperationBatch,
    OperationDTO,
    OperationSelection,
    OperationState,
    OperationType,
    ServiceFields,
    SourceListing,
    StepDTO,
)


class Database(ABC):
    """Модуль базы данных сервиса-обертки.

    Каждый метод — одна транзакция. Метод бросает `PrimitiveRefusedError`, если его условие
    не выполнено, `OperationNotFoundError`, если операции нет, и `DatabaseUnavailableError`,
    если база не может выполнить вызов.
    """

    @abstractmethod
    async def close(self) -> None:
        """Освободить соединения. Вызывается при остановке сервиса."""

    @abstractmethod
    async def issue_operation_id(
        self, *, operation_id: UUID, client_id: UUID, expires_at: datetime
    ) -> tuple[IssuedIdDTO, bool]:
        """Записать id изменяющей операции, выданный сервису-пользователю.

        Возвращает запись и признак, создал ли ее этот вызов. Повтор с тем же id возвращает
        существующую запись.
        """

    @abstractmethod
    async def delete_expired_operation_ids(self) -> int:
        """Удалить просроченные выданные id. Возвращает, сколько удалено."""

    @abstractmethod
    async def create_operation(
        self,
        *,
        operation_id: UUID,
        type: OperationType,
        params: dict[str, Any],
        client_id: UUID,
        client_name: str,
        deadline: datetime,
        reserve_names: Collection[FileName] = (),
        lock_new_files: Collection[UUID] = (),
        lock_existing_files: Collection[UUID] = (),
        reserve_existing_names: bool = False,
    ) -> tuple[OperationDTO, bool]:
        """Примитив 1: создать операцию в состоянии `created` с ее резервированиями и блокировками.

        Изменяющая операция расходует id, выданный этому сервису-пользователю. После вставок
        проверяется по индексу, что резервируемых имен в нем нет, а `lock_existing_files` в нем
        есть, а по индексу и резервированиям — что путь нового файла не проходит через другой файл
        и сам не занят директорией источника: такой файл тоже попадает в `names_taken`. При любом
        отказе не остается ни одной строки, а выданный id остается в силе.

        С `reserve_existing_names` (удаление) резервируются и имена `lock_existing_files`, взятые
        из их индексных записей. По индексу эти имена не проверяются.

        Возвращает операцию и признак, создал ли ее этот вызов. Повтор с id операции того же
        сервиса-пользователя возвращает эту операцию и ничего не проверяет.
        """

    @abstractmethod
    async def get_operation(self, operation_id: UUID) -> OperationDTO: ...

    @abstractmethod
    async def list_steps(self, operation_id: UUID) -> list[StepDTO]:
        """Шаги операции по возрастанию номера."""

    @abstractmethod
    async def transition(
        self,
        operation_id: UUID,
        *,
        expected_state: OperationState,
        expected_version: int,
        new_state: OperationState,
    ) -> OperationDTO:
        """Compare-and-set состояния. Тем же действием записывает момент перехода.

        Как и все переходы, сбрасывает `resends` и `next_attempt_at`: они относятся к состоянию.
        """

    @abstractmethod
    async def set_service_fields(
        self, operation_id: UUID, *, expected_state: OperationState, fields: ServiceFields
    ) -> OperationDTO:
        """Примитив 10: изменить заданные служебные поля, если операция в `expected_state`.

        Состояние и версию не меняет: перевод с версией, прочитанной до изменения, проходит.
        """

    @abstractmethod
    async def select_operations(self, selection: OperationSelection) -> OperationBatch:
        """Выборка порцией для периодических задач."""

    @abstractmethod
    async def add_step(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
    ) -> tuple[StepDTO, bool]:
        """Добавить шаг, если операция в `expected_state`, а `number` — следующий по порядку.

        Возвращает шаг и признак, записал ли его этот вызов. Повтор с тем же id шага
        возвращает записанный шаг.
        """

    @abstractmethod
    async def replace_tokens(self, operation_id: UUID, tokens: Mapping[str, UUID | None]) -> None:
        """Примитив 9: аннулировать токены операции и записать `tokens`, если она в `created`.

        `tokens` — токен и файл, который он позволяет скачать; у токена загрузки файла нет.
        """

    @abstractmethod
    async def start_upload(
        self, token: str, *, deadline: datetime, limit: int | None = None
    ) -> OperationDTO:
        """Примитив 4: проверить токен и перевести его операцию из `created` в `uploading`.

        Тем же действием записывает `deadline` — крайний срок `uploading` — и удаляет токен:
        из двух одновременных проверок одного токена проходит одна. Неизвестный токен, в том
        числе уже использованный или замененный, получает отказ `token_not_found`. Токен, крайний
        срок операции которого (ttl токена) прошел по часам базы, — отказ `token_expired`.
        С `limit` тем же действием проверяется предел одновременных передач сервиса-пользователя:
        если с этой передачей их больше, отказ `transfer_limit_reached`.
        """

    @abstractmethod
    async def start_download(self, token: str, *, limit: int) -> DownloadStart:
        """Примитив 12: израсходовать токен скачивания. Операция остается в `created`.

        Отказы, при которых токен не расходуется: `token_not_found` — токена скачивания нет или
        он уже израсходован; `state_mismatch` — операция не в `created`; `token_expired` — как у
        примитива 4; `file_not_found` — файла токена нет в индексе; `file_locked` — на файле
        блокировка; `transfer_limit_reached` — с этой передачей у сервиса-пользователя больше
        `limit` одновременных передач. Из двух одновременных расходов одного токена проходит один.
        """

    @abstractmethod
    async def finish_download(self, operation_id: UUID, file_id: UUID) -> None:
        """Отметить конец передачи файла операции скачивания: она больше не идет и не занимает
        место в пределе одновременных передач. Повтор ничего не меняет."""

    @abstractmethod
    async def check_file_action(
        self, operation_id: UUID, *, expected_state: OperationState, step_number: int | None
    ) -> OperationDTO:
        """Условие примитива 8, которое проверяется непосредственно перед обращением к хранилищу.

        Операция в `expected_state`, а шаг `step_number` — следующий по порядку, то есть еще не
        записан. Без номера проверяется только состояние: так проверяется очистка корзины,
        которая шагом не является.
        """

    @abstractmethod
    async def upsert_index_entry(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
        entry: IndexEntryDTO,
        history: Collection[HistoryEntryDTO],
    ) -> tuple[StepDTO, bool]:
        """Примитив 7: задать индексную запись файла и все строки его истории, записав шаг.

        Запись создается или заменяется по id файла. Строки истории приводятся к `history`,
        списку из json файла: недостающие вставляются, лишние удаляются, существующие не
        меняются. Поэтому тот же вызов восстанавливает запись по прежнему json при откате.
        Запись с парой «источник + имя» другого файла получает отказ `name_taken`. Условия шага
        и повтор — как у `add_step`; повтор возвращает записанный шаг и индекс не трогает.
        """

    @abstractmethod
    async def delete_index_entry(
        self,
        operation_id: UUID,
        *,
        step_id: UUID,
        number: int,
        expected_state: OperationState,
        data: dict[str, Any],
        file_id: UUID,
    ) -> tuple[StepDTO, bool]:
        """Примитив 7: удалить индексную запись файла вместе с его историей, записав шаг.

        Записи может уже не быть. Условия шага и повтор — как у `add_step`.
        """

    @abstractmethod
    async def search_index(self, search: IndexSearch) -> IndexPage:
        """Индексные записи по условиям, страницей в порядке даты добавления, затем id файла.

        Чтение: ничего не блокирует, блокировки файлов проверяет вызывающий.
        """

    @abstractmethod
    async def find_locked(self, file_ids: Collection[UUID]) -> list[UUID]:
        """Те из `file_ids`, на которых стоит блокировка файла. Чтение: ничего не блокирует."""

    @abstractmethod
    async def list_sources(self, source: str | None) -> SourceListing:
        """Источники следующего уровня под `source`, склеенным через «/», а без него — верхнего
        уровня, по имени. Считается только по индексу, блокировок не учитывает."""

    @abstractmethod
    async def create_index_entry(
        self, *, entry: IndexEntryDTO, history: Collection[HistoryEntryDTO]
    ) -> tuple[IndexEntryDTO, bool]:
        """Создать индексную запись и ее историю без операции и шага (при сканировании).

        Возвращает запись и признак, создал ли ее этот вызов. Повтор с тем же `file_id` и той же
        парой «источник + имя» возвращает существующую запись и ничего не меняет. Занятая пара
        «источник + имя» другого файла или другой путь того же `file_id` получают отказ
        `name_taken`, индекс не изменен.
        """

    @abstractmethod
    async def clear_index(self) -> None:
        """Очистить индекс метаинформации и историю изменений. Операции, шаги, резервирования и
        блокировки не затрагиваются."""

    @abstractmethod
    async def get_index_status(self) -> IndexStatusDTO:
        """Пуст ли индекс и идет ли сейчас его построение сканированием."""

    @abstractmethod
    async def start_index_rebuild(self, *, clear: bool = False) -> IndexStatusDTO:
        """Включить признак построения индекса сканированием. С `clear=True` в той же транзакции
        очищает индекс и историю (полное перестроение)."""

    @abstractmethod
    async def finish_index_rebuild(self) -> IndexStatusDTO:
        """Снять признак построения индекса сканированием."""

    @abstractmethod
    async def complete_operation(
        self, operation_id: UUID, *, expected_state: OperationState, expected_version: int
    ) -> OperationDTO:
        """Примитив 5: перевод в `completed`, снятие резервирований и блокировок операции и
        аннулирование ее оставшихся токенов (они остаются только у скачивания)."""

    @abstractmethod
    async def roll_back_operation(
        self, operation_id: UUID, *, expected_state: OperationState, expected_version: int
    ) -> OperationDTO:
        """Примитив 6: снятие резервирований и блокировок, аннулирование токенов операции и
        перевод в `rolled_back`."""
