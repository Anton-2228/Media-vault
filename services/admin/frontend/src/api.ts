// Клиент API backend сервиса администрирования. Все запросы идут только на /api/*.

export type ApplicationStateFilter = "" | "pending" | "approved" | "rejected" | "issued";
export type ClientStateFilter = "" | "active" | "blocked" | "revoked";

export interface AdminSession {
  admin_id: string;
  username: string;
  expires_at: string;
}

export interface Application {
  application_id: string;
  name: string;
  description: string;
  state: string;
  rejection_reason: string | null;
  created_at: string;
  updated_at: string;
}

export interface Client {
  client_id: string;
  name: string;
  description: string;
  state: string;
  revocation_reason: string | null;
  created_at: string;
  updated_at: string;
}

export interface ReissuedSecret {
  client_id: string;
  name: string;
  state: string;
  secret: string;
}

export class ApiError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    public readonly retryAfter?: number,
    public readonly actualState?: string,
  ) {
    super(code);
    this.name = "ApiError";
  }
}

export interface AdminApi {
  getSession(): Promise<AdminSession>;
  login(username: string, password: string): Promise<AdminSession>;
  logout(): Promise<void>;
  listApplications(state?: ApplicationStateFilter): Promise<Application[]>;
  approveApplication(applicationId: string): Promise<Application>;
  rejectApplication(applicationId: string, reason: string): Promise<Application>;
  listClients(state?: ClientStateFilter): Promise<Client[]>;
  blockClient(clientId: string): Promise<Client>;
  unblockClient(clientId: string): Promise<Client>;
  revokeClient(clientId: string, reason: string): Promise<Client>;
  reissueClientSecret(clientId: string): Promise<ReissuedSecret>;
}

async function requestJson<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers);
  if (init.body !== undefined) {
    headers.set("Content-Type", "application/json");
  }

  let response: Response;
  try {
    response = await fetch(path, { ...init, headers, credentials: "same-origin" });
  } catch {
    throw new ApiError(0, "network_error");
  }

  if (response.status === 204) {
    return undefined as T;
  }

  const data = await response.json().catch(() => null);
  if (!response.ok) {
    const code = typeof data?.code === "string" ? data.code : `http_${response.status}`;
    const retryAfter = typeof data?.retry_after === "number" ? data.retry_after : undefined;
    const actualState = typeof data?.state === "string" ? data.state : undefined;
    throw new ApiError(response.status, code, retryAfter, actualState);
  }
  return data as T;
}

export const adminApi: AdminApi = {
  getSession: () => requestJson<AdminSession>("/api/auth/me"),
  login: (username, password) =>
    requestJson<AdminSession>("/api/auth/login", {
      method: "POST",
      body: JSON.stringify({ username, password }),
    }),
  logout: () => requestJson<void>("/api/auth/logout", { method: "POST" }),
  listApplications: async (state = "") => {
    const query = state ? `?state=${encodeURIComponent(state)}` : "";
    const result = await requestJson<{ applications: Application[] }>(`/api/applications${query}`);
    return result.applications;
  },
  approveApplication: (applicationId) =>
    requestJson<Application>(`/api/applications/${encodeURIComponent(applicationId)}/approve`, {
      method: "POST",
    }),
  rejectApplication: (applicationId, reason) =>
    requestJson<Application>(`/api/applications/${encodeURIComponent(applicationId)}/reject`, {
      method: "POST",
      body: JSON.stringify({ reason }),
    }),
  listClients: async (state = "") => {
    const query = state ? `?state=${encodeURIComponent(state)}` : "";
    const result = await requestJson<{ clients: Client[] }>(`/api/clients${query}`);
    return result.clients;
  },
  blockClient: (clientId) =>
    requestJson<Client>(`/api/clients/${encodeURIComponent(clientId)}/block`, {
      method: "POST",
    }),
  unblockClient: (clientId) =>
    requestJson<Client>(`/api/clients/${encodeURIComponent(clientId)}/unblock`, {
      method: "POST",
    }),
  revokeClient: (clientId, reason) =>
    requestJson<Client>(`/api/clients/${encodeURIComponent(clientId)}/revoke`, {
      method: "POST",
      body: JSON.stringify({ reason }),
    }),
  reissueClientSecret: (clientId) =>
    requestJson<ReissuedSecret>(`/api/clients/${encodeURIComponent(clientId)}/reissue-secret`, {
      method: "POST",
    }),
};

export function formatApiError(error: unknown): string {
  if (!(error instanceof ApiError)) {
    return "Произошла непредвиденная ошибка.";
  }
  switch (error.code) {
    case "invalid_credentials":
      return "Неверное имя пользователя или пароль.";
    case "too_many_login_attempts":
      return error.retryAfter
        ? `Слишком много неудачных попыток входа. Повторите через ${error.retryAfter} сек.`
        : "Слишком много неудачных попыток входа. Попробуйте позже.";
    case "auth_unavailable":
      return "Сервис авторизации временно недоступен.";
    case "not_found":
      return "Запись не найдена.";
    case "invalid_state":
      return "Состояние записи уже изменилось. Список обновлен.";
    case "network_error":
      return "Не удалось связаться с сервером администрирования.";
    case "http_422":
      return "Проверьте корректность заполненных полей.";
    default:
      return `Ошибка запроса (${error.status || error.code}).`;
  }
}
