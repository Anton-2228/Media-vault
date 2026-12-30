import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { App } from "../src/App";
import {
  type AdminApi,
  type AdminSession,
  ApiError,
  type Application,
  type Client,
  type ReissuedSecret,
} from "../src/api";

const SESSION: AdminSession = {
  admin_id: "11111111-1111-4111-8111-111111111111",
  username: "admin",
  expires_at: "2026-12-30T10:00:00Z",
};

function makeApplication(overrides: Partial<Application> = {}): Application {
  return {
    application_id: "22222222-2222-4222-8222-222222222222",
    name: "telegram-collector",
    description: "Собирает фото и видео из чатов Telegram",
    state: "pending",
    rejection_reason: null,
    created_at: "2026-12-29T15:30:00Z",
    updated_at: "2026-12-29T15:30:00Z",
    ...overrides,
  };
}

function makeClient(overrides: Partial<Client> = {}): Client {
  return {
    client_id: "33333333-3333-4333-8333-333333333333",
    name: "phone-sync",
    description: "Синхронизация фото с телефона",
    state: "active",
    revocation_reason: null,
    created_at: "2026-12-28T10:15:00Z",
    updated_at: "2026-12-28T10:15:00Z",
    ...overrides,
  };
}

function makeFakeApi(overrides: Partial<AdminApi> = {}): AdminApi {
  return {
    getSession: vi.fn().mockRejectedValue(new ApiError(401, "unauthorized")),
    login: vi.fn().mockResolvedValue(SESSION),
    logout: vi.fn().mockResolvedValue(undefined),
    listApplications: vi.fn().mockResolvedValue([makeApplication()]),
    approveApplication: vi.fn().mockResolvedValue(makeApplication({ state: "approved" })),
    rejectApplication: vi.fn().mockImplementation(async (_id, reason) =>
      makeApplication({ state: "rejected", rejection_reason: reason }),
    ),
    listClients: vi.fn().mockResolvedValue([makeClient()]),
    blockClient: vi.fn().mockResolvedValue(makeClient({ state: "blocked" })),
    unblockClient: vi.fn().mockResolvedValue(makeClient({ state: "active" })),
    revokeClient: vi.fn().mockImplementation(async (_id, reason) =>
      makeClient({ state: "revoked", revocation_reason: reason }),
    ),
    reissueClientSecret: vi.fn().mockResolvedValue({
      client_id: "33333333-3333-4333-8333-333333333333",
      name: "phone-sync",
      state: "active",
      secret: "reissued-one-time-secret-value-xyz",
    } satisfies ReissuedSecret),
    ...overrides,
  };
}

describe("Admin UI: вход и заявки", () => {
  it("показывает форму входа без сессии и пускает в список заявок после входа", async () => {
    const user = userEvent.setup();
    const api = makeFakeApi();

    render(<App api={api} />);

    expect(await screen.findByText("Вход в сервис администрирования")).toBeInTheDocument();

    await user.type(screen.getByLabelText("Имя пользователя"), "admin");
    await user.type(screen.getByLabelText("Пароль"), "secret-pass");
    await user.click(screen.getByRole("button", { name: "Войти" }));

    expect(api.login).toHaveBeenCalledWith("admin", "secret-pass");
    expect(await screen.findByText("Заявки на регистрацию")).toBeInTheDocument();
    expect(await screen.findByText("telegram-collector")).toBeInTheDocument();
    expect(screen.getByText("Собирает фото и видео из чатов Telegram")).toBeInTheDocument();
    expect(screen.getByText(/Подана:/)).toBeInTheDocument();
  });

  it("показывает ошибки входа (неверные данные и блокировка адреса)", async () => {
    const user = userEvent.setup();
    const api = makeFakeApi({
      login: vi
        .fn()
        .mockRejectedValueOnce(new ApiError(401, "invalid_credentials"))
        .mockRejectedValueOnce(new ApiError(429, "too_many_login_attempts", 900)),
    });

    render(<App api={api} />);
    await screen.findByLabelText("Имя пользователя");

    await user.type(screen.getByLabelText("Имя пользователя"), "admin");
    await user.type(screen.getByLabelText("Пароль"), "wrong");
    await user.click(screen.getByRole("button", { name: "Войти" }));

    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Неверное имя пользователя или пароль.",
    );
    expect(screen.getByLabelText("Пароль")).toHaveValue("");

    await user.type(screen.getByLabelText("Пароль"), "wrong-again");
    await user.click(screen.getByRole("button", { name: "Войти" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("900 сек");
  });

  it("одобряет заявку и обновляет список", async () => {
    const user = userEvent.setup();
    const pendingApp = makeApplication();
    const api = makeFakeApi({
      getSession: vi.fn().mockResolvedValue(SESSION),
      listApplications: vi.fn().mockResolvedValueOnce([pendingApp]).mockResolvedValueOnce([]),
    });

    render(<App api={api} />);
    await screen.findByText("telegram-collector");

    await user.click(screen.getByRole("button", { name: "Одобрить" }));

    expect(api.approveApplication).toHaveBeenCalledWith(pendingApp.application_id);
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Заявка «telegram-collector» одобрена.",
    );
    expect(await screen.findByText("Заявок с выбранным статусом нет.")).toBeInTheDocument();
  });

  it("отклоняет заявку с указанием причины", async () => {
    const user = userEvent.setup();
    const pendingApp = makeApplication();
    const api = makeFakeApi({
      getSession: vi.fn().mockResolvedValue(SESSION),
      listApplications: vi.fn().mockResolvedValueOnce([pendingApp]).mockResolvedValueOnce([]),
    });

    render(<App api={api} />);
    await screen.findByText("telegram-collector");

    await user.click(screen.getByRole("button", { name: "Отклонить" }));
    await user.type(
      screen.getByLabelText("Причина отклонения"),
      "  Неизвестный источник данных  ",
    );
    await user.click(screen.getByRole("button", { name: "Подтвердить отклонение" }));

    expect(api.rejectApplication).toHaveBeenCalledWith(
      pendingApp.application_id,
      "Неизвестный источник данных",
    );
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Заявка «telegram-collector» отклонена.",
    );
  });

  it("переключает фильтр заявок и возвращает на вход при 401 или выходе", async () => {
    const user = userEvent.setup();
    const rejectedApp = makeApplication({
      state: "rejected",
      rejection_reason: "Дубликат",
    });
    const listApplications = vi
      .fn()
      .mockResolvedValueOnce([])
      .mockResolvedValueOnce([rejectedApp])
      .mockRejectedValueOnce(new ApiError(401, "unauthorized"));
    const api = makeFakeApi({
      getSession: vi.fn().mockResolvedValue(SESSION),
      listApplications,
    });

    render(<App api={api} />);
    await screen.findByText("Заявок с выбранным статусом нет.");

    await user.click(screen.getByRole("tab", { name: "Отклонены" }));
    expect(listApplications).toHaveBeenLastCalledWith("rejected");
    expect(await screen.findByText("Дубликат")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Обновить" }));
    await waitFor(() =>
      expect(screen.getByText("Вход в сервис администрирования")).toBeInTheDocument(),
    );
  });
});

describe("Admin UI: сервисы-пользователи", () => {
  it("переключается в раздел сервисов-пользователей, фильтрует, блокирует и разблокирует", async () => {
    const user = userEvent.setup();
    const activeClient = makeClient();
    const blockedClient = makeClient({ state: "blocked" });
    const listClients = vi
      .fn()
      .mockResolvedValueOnce([activeClient])
      .mockResolvedValueOnce([blockedClient])
      .mockResolvedValueOnce([activeClient])
      .mockResolvedValueOnce([blockedClient]);
    const api = makeFakeApi({
      getSession: vi.fn().mockResolvedValue(SESSION),
      listClients,
    });

    render(<App api={api} />);
    await screen.findByText("Заявки на регистрацию");

    await user.click(screen.getByRole("button", { name: "Сервисы-пользователи" }));
    expect(window.location.pathname).toBe("/clients");
    expect(await screen.findByRole("heading", { name: "Сервисы-пользователи" })).toBeInTheDocument();
    expect(await screen.findByText("phone-sync")).toBeInTheDocument();
    expect(screen.getByText(`ID: ${activeClient.client_id}`)).toBeInTheDocument();
    expect(screen.getByText("Синхронизация фото с телефона")).toBeInTheDocument();
    expect(screen.getByText("Активен")).toBeInTheDocument();

    // Блокировка активного сервиса-пользователя.
    await user.click(screen.getByRole("button", { name: "Заблокировать" }));
    expect(api.blockClient).toHaveBeenCalledWith(activeClient.client_id);
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Сервис-пользователь «phone-sync» заблокирован.",
    );
    expect(screen.getByText("Заблокирован")).toBeInTheDocument();

    // Разблокировка заблокированного сервиса-пользователя.
    await user.click(screen.getByRole("button", { name: "Разблокировать" }));
    expect(api.unblockClient).toHaveBeenCalledWith(activeClient.client_id);
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Сервис-пользователь «phone-sync» разблокирован.",
    );
    expect(screen.getByText("Активен")).toBeInTheDocument();

    // Фильтрация по состоянию.
    await user.click(screen.getByRole("tab", { name: "Заблокированные" }));
    expect(listClients).toHaveBeenLastCalledWith("blocked");
  });

  it("отзывает регистрацию с причиной и скрывает действия для отозванного", async () => {
    const user = userEvent.setup();
    window.history.replaceState(null, "", "/clients");
    const blockedClient = makeClient({ state: "blocked" });
    const revokedClient = makeClient({
      state: "revoked",
      revocation_reason: "Сервис выведен из эксплуатации",
    });
    const api = makeFakeApi({
      getSession: vi.fn().mockResolvedValue(SESSION),
      listClients: vi.fn().mockResolvedValueOnce([blockedClient]).mockResolvedValueOnce([revokedClient]),
    });

    render(<App api={api} />);
    await screen.findByText("phone-sync");

    await user.click(screen.getByRole("button", { name: "Отозвать" }));
    await user.type(
      screen.getByLabelText("Причина отзыва"),
      "  Сервис выведен из эксплуатации  ",
    );
    await user.click(screen.getByRole("button", { name: "Подтвердить отзыв" }));

    expect(api.revokeClient).toHaveBeenCalledWith(
      blockedClient.client_id,
      "Сервис выведен из эксплуатации",
    );
    expect(await screen.findByRole("status")).toHaveTextContent(
      "Регистрация сервиса-пользователя «phone-sync» отозвана.",
    );
    expect(screen.getByText("Сервис выведен из эксплуатации")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Заблокировать" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Разблокировать" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Перевыпустить секрет" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Отозвать" })).not.toBeInTheDocument();
  });

  it("перевыпускает секрет с однократным показом без сохранения после закрытия или ухода", async () => {
    const user = userEvent.setup();
    window.history.replaceState(null, "", "/clients");
    const client = makeClient();
    const api = makeFakeApi({
      getSession: vi.fn().mockResolvedValue(SESSION),
      listClients: vi.fn().mockResolvedValue([client]),
    });

    render(<App api={api} />);
    await screen.findByText("phone-sync");

    // Перевыпуск требует подтверждения.
    await user.click(screen.getByRole("button", { name: "Перевыпустить секрет" }));
    expect(api.reissueClientSecret).not.toHaveBeenCalled();
    await user.click(screen.getByRole("button", { name: "Подтвердить перевыпуск" }));

    expect(api.reissueClientSecret).toHaveBeenCalledWith(client.client_id);
    const secretRegion = await screen.findByRole("region", {
      name: "Новый секрет сервиса-пользователя",
    });
    expect(secretRegion).toHaveTextContent("reissued-one-time-secret-value-xyz");
    expect(window.localStorage.length).toBe(0);
    expect(window.sessionStorage.length).toBe(0);

    // Скрытие убирает секрет из DOM навсегда.
    await user.click(screen.getByRole("button", { name: "Скрыть секрет" }));
    expect(screen.queryByText("reissued-one-time-secret-value-xyz")).not.toBeInTheDocument();

    // Повторный перевыпуск и уход в другой раздел также стирают секрет.
    await user.click(screen.getByRole("button", { name: "Перевыпустить секрет" }));
    await user.click(screen.getByRole("button", { name: "Подтвердить перевыпуск" }));
    expect(await screen.findByText("reissued-one-time-secret-value-xyz")).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Заявки" }));
    await screen.findByRole("heading", { name: "Заявки на регистрацию" });
    await user.click(screen.getByRole("button", { name: "Сервисы-пользователи" }));
    await screen.findByText("phone-sync");
    expect(screen.queryByText("reissued-one-time-secret-value-xyz")).not.toBeInTheDocument();
  });

  it("обрабатывает конфликт состояния (409) и потерю сессии (401) в списке сервисов", async () => {
    const user = userEvent.setup();
    window.history.replaceState(null, "", "/clients");
    const client = makeClient();
    const listClients = vi
      .fn()
      .mockResolvedValueOnce([client])
      .mockResolvedValueOnce([makeClient({ state: "revoked" })]);
    const api = makeFakeApi({
      getSession: vi.fn().mockResolvedValue(SESSION),
      listClients,
      blockClient: vi.fn().mockRejectedValueOnce(new ApiError(409, "invalid_state", undefined, "revoked")),
    });

    render(<App api={api} />);
    await screen.findByText("phone-sync");

    await user.click(screen.getByRole("button", { name: "Заблокировать" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Состояние записи уже изменилось. Список обновлен.",
    );
    expect(listClients).toHaveBeenCalledTimes(2);
    expect(screen.getByText("Отозван")).toBeInTheDocument();

    // Потеря сессии возвращает на экран входа.
    listClients.mockRejectedValueOnce(new ApiError(401, "unauthorized"));
    await user.click(screen.getByRole("button", { name: "Обновить" }));
    await waitFor(() =>
      expect(screen.getByText("Вход в сервис администрирования")).toBeInTheDocument(),
    );
  });
});
