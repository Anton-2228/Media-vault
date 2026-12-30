import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { App } from "../src/App";
import { type AdminApi, type AdminSession, ApiError, type Application } from "../src/api";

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
