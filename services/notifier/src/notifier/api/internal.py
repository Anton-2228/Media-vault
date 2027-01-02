"""Внутренние HTTP-эндпоинты сервиса-нотифайера (поручения сервиса авторизации)."""

import asyncio
from uuid import UUID

from fastapi import APIRouter, Request, Response, status
from pydantic import BaseModel, ConfigDict, Field

from notifier.orders import AuthOrderAction, AuthOrderService

internal_router = APIRouter(prefix="/internal")


class AuthOrderRequest(BaseModel):
    """Исходящее поручение сервиса авторизации; незнакомые поля игнорируются."""

    model_config = ConfigDict(extra="ignore")

    order_id: UUID
    action: AuthOrderAction
    client_id: UUID
    client_name: str = Field(min_length=1)


@internal_router.post("/auth-orders", status_code=status.HTTP_204_NO_CONTENT)
async def handle_auth_order(body: AuthOrderRequest, request: Request) -> Response:
    """Принять поручение `auth` о блокировке или отзыве регистрации сервиса-пользователя."""
    orders: AuthOrderService = request.app.state.orders
    await asyncio.to_thread(
        orders.handle_order,
        order_id=body.order_id,
        action=body.action,
        client_id=body.client_id,
        client_name=body.client_name,
    )
    return Response(status_code=status.HTTP_204_NO_CONTENT)
