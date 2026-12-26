from wrapper.database.dto import (
    FileLockDTO,
    HistoryEntryDTO,
    IndexEntryDTO,
    IndexStateDTO,
    IssuedIdDTO,
    NameReservationDTO,
    OperationDTO,
    StepDTO,
    TokenDTO,
)
from wrapper.database.models import (
    FileLockModel,
    HistoryEntryModel,
    IndexEntryModel,
    IndexStateModel,
    IssuedIdModel,
    NameReservationModel,
    OperationModel,
    StepModel,
    TokenModel,
)


class OperationMapper:
    @staticmethod
    def to_dto(model: OperationModel) -> OperationDTO:
        return OperationDTO.model_validate(model)


class StepMapper:
    @staticmethod
    def to_dto(model: StepModel) -> StepDTO:
        return StepDTO.model_validate(model)


class IssuedIdMapper:
    @staticmethod
    def to_dto(model: IssuedIdModel) -> IssuedIdDTO:
        return IssuedIdDTO.model_validate(model)


class NameReservationMapper:
    @staticmethod
    def to_dto(model: NameReservationModel) -> NameReservationDTO:
        return NameReservationDTO.model_validate(model)


class FileLockMapper:
    @staticmethod
    def to_dto(model: FileLockModel) -> FileLockDTO:
        return FileLockDTO.model_validate(model)


class TokenMapper:
    @staticmethod
    def to_dto(model: TokenModel) -> TokenDTO:
        return TokenDTO.model_validate(model)


class IndexEntryMapper:
    @staticmethod
    def to_dto(model: IndexEntryModel) -> IndexEntryDTO:
        return IndexEntryDTO.model_validate(model)


class HistoryEntryMapper:
    @staticmethod
    def to_dto(model: HistoryEntryModel) -> HistoryEntryDTO:
        return HistoryEntryDTO.model_validate(model)


class IndexStateMapper:
    @staticmethod
    def to_dto(model: IndexStateModel) -> IndexStateDTO:
        return IndexStateDTO.model_validate(model)
