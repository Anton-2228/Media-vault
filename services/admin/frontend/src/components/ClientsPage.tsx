import { type FormEvent, useCallback, useEffect, useState } from "react";

import {
  type AdminApi,
  ApiError,
  type Client,
  type ClientStateFilter,
  type ReissuedSecret,
  formatApiError,
} from "../api";
import { formatDate } from "../format";

interface ClientsPageProps {
  api: AdminApi;
  onUnauthorized: () => void;
}

type PendingAction = { kind: "revoke" | "reissue"; clientId: string } | null;

const STATE_FILTERS: { value: ClientStateFilter; label: string }[] = [
  { value: "", label: "Все" },
  { value: "active", label: "Активные" },
  { value: "blocked", label: "Заблокированные" },
  { value: "revoked", label: "Отозванные" },
];

const STATE_LABELS: Record<string, string> = {
  active: "Активен",
  blocked: "Заблокирован",
  revoked: "Отозван",
};

// Экран зарегистрированных сервисов-пользователей: блокировка, разблокировка, отзыв и перевыпуск секрета.
export function ClientsPage({ api, onUnauthorized }: ClientsPageProps) {
  const [filter, setFilter] = useState<ClientStateFilter>("");
  const [clients, setClients] = useState<Client[]>([]);
  const [loading, setLoading] = useState(true);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [pendingAction, setPendingAction] = useState<PendingAction>(null);
  const [reason, setReason] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  // Перевыпущенный секрет держится только в локальном состоянии до скрытия или ухода со страницы.
  const [reissuedSecret, setReissuedSecret] = useState<ReissuedSecret | null>(null);
  const [copied, setCopied] = useState(false);

  const loadClients = useCallback(
    async (stateFilter: ClientStateFilter, keepError = false) => {
      setLoading(true);
      if (!keepError) setError(null);
      try {
        setClients(await api.listClients(stateFilter));
      } catch (err) {
        if (err instanceof ApiError && err.status === 401) {
          onUnauthorized();
          return;
        }
        setError(formatApiError(err));
      } finally {
        setLoading(false);
      }
    },
    [api, onUnauthorized],
  );

  useEffect(() => {
    void loadClients(filter);
  }, [filter, loadClients]);

  async function runClientAction<T>(
    clientId: string,
    action: () => Promise<T>,
    onSuccess: (result: T) => void,
  ) {
    setBusyId(clientId);
    setError(null);
    setNotice(null);
    try {
      const result = await action();
      onSuccess(result);
      await loadClients(filter);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onUnauthorized();
        return;
      }
      setError(formatApiError(err));
      if (err instanceof ApiError && err.code === "invalid_state") {
        setPendingAction(null);
        await loadClients(filter, true);
      }
    } finally {
      setBusyId(null);
    }
  }

  function handleBlock(client: Client) {
    setPendingAction(null);
    void runClientAction(
      client.client_id,
      () => api.blockClient(client.client_id),
      () => setNotice(`Сервис-пользователь «${client.name}» заблокирован.`),
    );
  }

  function handleUnblock(client: Client) {
    setPendingAction(null);
    void runClientAction(
      client.client_id,
      () => api.unblockClient(client.client_id),
      () => setNotice(`Сервис-пользователь «${client.name}» разблокирован.`),
    );
  }

  function handleRevokeSubmit(event: FormEvent<HTMLFormElement>, client: Client) {
    event.preventDefault();
    const cleanedReason = reason.trim();
    if (!cleanedReason) {
      setError("Укажите причину отзыва регистрации.");
      return;
    }
    void runClientAction(
      client.client_id,
      () => api.revokeClient(client.client_id, cleanedReason),
      () => {
        setPendingAction(null);
        setReason("");
        if (reissuedSecret?.client_id === client.client_id) {
          setReissuedSecret(null);
          setCopied(false);
        }
        setNotice(`Регистрация сервиса-пользователя «${client.name}» отозвана.`);
      },
    );
  }

  function handleReissueConfirm(client: Client) {
    void runClientAction(
      client.client_id,
      () => api.reissueClientSecret(client.client_id),
      (result) => {
        setPendingAction(null);
        setReissuedSecret(result);
        setCopied(false);
      },
    );
  }

  async function handleCopySecret() {
    if (!reissuedSecret) return;
    try {
      if (!navigator.clipboard?.writeText) throw new Error("clipboard unavailable");
      await navigator.clipboard.writeText(reissuedSecret.secret);
      setCopied(true);
    } catch {
      setError("Не удалось скопировать секрет в буфер обмена. Скопируйте его вручную.");
    }
  }

  return (
    <section className="stack">
      <div className="toolbar">
        <div className="filters" role="tablist" aria-label="Фильтр сервисов-пользователей по состоянию">
          {STATE_FILTERS.map((item) => (
            <button
              key={item.value || "all"}
              type="button"
              role="tab"
              aria-selected={filter === item.value}
              className={`btn btn-tab ${filter === item.value ? "is-active" : ""}`}
              onClick={() => {
                setPendingAction(null);
                setReason("");
                setNotice(null);
                setFilter(item.value);
              }}
            >
              {item.label}
            </button>
          ))}
        </div>
        <button type="button" className="btn" disabled={loading} onClick={() => void loadClients(filter)}>
          Обновить
        </button>
      </div>

      {reissuedSecret && (
        <section className="card secret-panel stack" role="region" aria-label="Новый секрет сервиса-пользователя">
          <div>
            <h2>Новый секрет для «{reissuedSecret.name}»</h2>
            <p className="muted small mono">ID: {reissuedSecret.client_id}</p>
          </div>
          <p className="small">
            Секрет показывается один раз. Сохраните и передайте его сервису-пользователю сейчас —
            после закрытия этого блока посмотреть его повторно нельзя.
          </p>
          <code className="secret-value" data-testid="reissued-secret-value">
            {reissuedSecret.secret}
          </code>
          <div className="actions">
            <button type="button" className="btn btn-primary" onClick={() => void handleCopySecret()}>
              {copied ? "Скопировано" : "Скопировать секрет"}
            </button>
            <button
              type="button"
              className="btn"
              onClick={() => {
                setReissuedSecret(null);
                setCopied(false);
              }}
            >
              Скрыть секрет
            </button>
          </div>
        </section>
      )}

      {notice && <p className="alert alert-success" role="status">{notice}</p>}
      {error && <p className="alert alert-error" role="alert">{error}</p>}

      {loading ? (
        <p className="muted">Загрузка сервисов-пользователей...</p>
      ) : clients.length === 0 ? (
        <div className="card">
          <p className="muted">Сервисов-пользователей с выбранным статусом нет.</p>
        </div>
      ) : (
        <div className="stack">
          {clients.map((client) => {
            const isRevoked = client.state === "revoked";
            const isBusy = busyId === client.client_id;
            const actionKind = pendingAction?.clientId === client.client_id ? pendingAction.kind : null;
            return (
              <article key={client.client_id} className="card">
                <div className="item-head">
                  <div>
                    <h2 className="item-title">{client.name}</h2>
                    <p className="muted small mono">ID: {client.client_id}</p>
                    <p className="muted small">Зарегистрирован: {formatDate(client.created_at)}</p>
                  </div>
                  <span className={`badge badge-${client.state}`}>
                    {STATE_LABELS[client.state] ?? client.state}
                  </span>
                </div>
                <p className="item-desc">{client.description}</p>
                {client.revocation_reason && (
                  <p className="small">
                    <strong>Причина отзыва:</strong> {client.revocation_reason}
                  </p>
                )}

                {!isRevoked && !actionKind && (
                  <div className="actions">
                    {client.state === "active" && (
                      <button type="button" className="btn" disabled={isBusy} onClick={() => handleBlock(client)}>
                        Заблокировать
                      </button>
                    )}
                    {client.state === "blocked" && (
                      <button type="button" className="btn btn-primary" disabled={isBusy} onClick={() => handleUnblock(client)}>
                        Разблокировать
                      </button>
                    )}
                    <button
                      type="button"
                      className="btn"
                      disabled={isBusy}
                      onClick={() => {
                        setError(null);
                        setPendingAction({ kind: "reissue", clientId: client.client_id });
                      }}
                    >
                      Перевыпустить секрет
                    </button>
                    <button
                      type="button"
                      className="btn btn-danger"
                      disabled={isBusy}
                      onClick={() => {
                        setError(null);
                        setReason("");
                        setPendingAction({ kind: "revoke", clientId: client.client_id });
                      }}
                    >
                      Отозвать
                    </button>
                  </div>
                )}

                {!isRevoked && actionKind === "reissue" && (
                  <div className="stack inline-panel">
                    <p className="small">
                      Старый секрет и все действующие bearer-token-ы этого сервиса-пользователя
                      сразу перестанут работать. Новый секрет будет показан один раз.
                    </p>
                    <div className="actions">
                      <button type="button" className="btn btn-primary" disabled={isBusy} onClick={() => handleReissueConfirm(client)}>
                        Подтвердить перевыпуск
                      </button>
                      <button type="button" className="btn" disabled={isBusy} onClick={() => setPendingAction(null)}>
                        Отмена
                      </button>
                    </div>
                  </div>
                )}

                {!isRevoked && actionKind === "revoke" && (
                  <form className="stack inline-panel" onSubmit={(e) => handleRevokeSubmit(e, client)}>
                    <p className="small">
                      Отзыв регистрации необратим: все токены перестанут действовать, подписки
                      будут удалены, а название освободится.
                    </p>
                    <label className="field">
                      <span>Причина отзыва</span>
                      <textarea
                        rows={3}
                        maxLength={2000}
                        value={reason}
                        onChange={(e) => setReason(e.target.value)}
                        placeholder="Укажите причину отзыва регистрации"
                        disabled={isBusy}
                        required
                      />
                    </label>
                    <div className="actions">
                      <button type="submit" className="btn btn-danger" disabled={isBusy}>
                        Подтвердить отзыв
                      </button>
                      <button
                        type="button"
                        className="btn"
                        disabled={isBusy}
                        onClick={() => {
                          setPendingAction(null);
                          setReason("");
                        }}
                      >
                        Отмена
                      </button>
                    </div>
                  </form>
                )}
              </article>
            );
          })}
        </div>
      )}
    </section>
  );
}
