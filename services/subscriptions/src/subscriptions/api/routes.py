from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Request, Response, status

from subscriptions.api.schemas import (
    AuthOrderRequest,
    ClientHeaders,
    SubscriptionRequest,
    SubscriptionResponse,
    SubscriptionsListResponse,
)
from subscriptions.service import Client, RevocationService, SubscriptionsService

router = APIRouter(prefix="/subscriptions")
internal_router = APIRouter(prefix="/internal")


def _get_service(request: Request) -> SubscriptionsService:
    return request.app.state.service


def _get_revocation(request: Request) -> RevocationService:
    return request.app.state.revocation


def _get_client(headers: Annotated[ClientHeaders, Header()]) -> Client:
    return Client(id=headers.x_client_id, name=headers.x_client_name)


ServiceDep = Annotated[SubscriptionsService, Depends(_get_service)]
RevocationDep = Annotated[RevocationService, Depends(_get_revocation)]
ClientDep = Annotated[Client, Depends(_get_client)]


@router.post("", status_code=status.HTTP_201_CREATED)
def create_subscription(
    body: SubscriptionRequest, client: ClientDep, service: ServiceDep
) -> SubscriptionResponse:
    created = service.create(client, change_type=body.change_type, filters=body.filters.to_dto())
    return SubscriptionResponse.from_dto(created)


@router.get("")
def list_subscriptions(client: ClientDep, service: ServiceDep) -> SubscriptionsListResponse:
    items = service.list(client)
    return SubscriptionsListResponse(
        subscriptions=[SubscriptionResponse.from_dto(item) for item in items]
    )


@router.get("/{subscription_id}")
def get_subscription(
    subscription_id: UUID, client: ClientDep, service: ServiceDep
) -> SubscriptionResponse:
    return SubscriptionResponse.from_dto(service.get(client, subscription_id))


@router.put("/{subscription_id}")
def update_subscription(
    subscription_id: UUID, body: SubscriptionRequest, client: ClientDep, service: ServiceDep
) -> SubscriptionResponse:
    updated = service.update(
        client, subscription_id, change_type=body.change_type, filters=body.filters.to_dto()
    )
    return SubscriptionResponse.from_dto(updated)


@router.delete("/{subscription_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_subscription(subscription_id: UUID, client: ClientDep, service: ServiceDep) -> Response:
    service.delete(client, subscription_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@internal_router.post("/auth-orders", status_code=status.HTTP_204_NO_CONTENT)
def handle_auth_order(body: AuthOrderRequest, revocation: RevocationDep) -> Response:
    revocation.handle_order(
        order_id=body.order_id,
        action=body.action,
        client_id=body.client_id,
        client_name=body.client_name,
    )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
