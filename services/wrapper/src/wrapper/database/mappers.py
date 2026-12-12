from wrapper.database.dto import OperationDTO, StepDTO
from wrapper.database.models import OperationModel, StepModel


class OperationMapper:
    @staticmethod
    def to_dto(model: OperationModel) -> OperationDTO:
        return OperationDTO.model_validate(model)


class StepMapper:
    @staticmethod
    def to_dto(model: StepModel) -> StepDTO:
        return StepDTO.model_validate(model)
