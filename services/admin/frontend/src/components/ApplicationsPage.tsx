import { type FormEvent, useCallback, useEffect, useState } from "react";

import {
  type AdminApi,
  ApiError,
  type Application,
  type ApplicationStateFilter,
  formatApiError,
} from "../api";

interface ApplicationsPageProps {
  api: AdminApi;
  onUnauthorized: () => void;
}

const STATE_FILTERS: { value: ApplicationStateFilter; label: string }[] = [
  { value: "pending", label: "Ожидают" },
  { value: "", label: "Все" },
  { value: "approved", label: "Одобрены" },
  { value: "rejected", label: "Отклонены" },
  { value: "issued", label: "Выданы" },
];

const STATE_LABELS: Record<string, string> = {
  pending: "Ожидает",
  approved: "Одобрена",
  rejected: "Отклонена",
  issued: "Выдана",
};

function formatDate(iso: string): string {
  const parsed = new Date(iso);
  return Number.isNaN(parsed.getTime())
    ? iso
    : parsed.toLocaleString("ru-RU", { dateStyle: "short", timeStyle: "short" });
}

// Экран списка заявок на регистрацию сервисов-пользователей с одобрением и отклонением.
export function ApplicationsPage({ api, onUnauthorized }: ApplicationsPageProps) {
  const [filter, setFilter] = useState<ApplicationStateFilter>("pending");
  const [applications, setApplications] = useState<Application[]>([]);
  const [loading, setLoading] = useState(true);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [rejectingId, setRejectingId] = useState<string | null>(null);
  const [reason, setReason] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);

  const loadApplications = useCallback(
    async (stateFilter: ApplicationStateFilter) => {
      setLoading(true);
      setError(null);
      try {
        setApplications(await api.listApplications(stateFilter));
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
    void loadApplications(filter);
  }, [filter, loadApplications]);

  async function handleApprove(app: Application) {
    setBusyId(app.application_id);
    setError(null);
    setNotice(null);
    try {
      await api.approveApplication(app.application_id);
      setNotice(`Заявка «${app.name}» одобрена.`);
      await loadApplications(filter);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onUnauthorized();
        return;
      }
      setError(formatApiError(err));
      if (err instanceof ApiError && err.code === "invalid_state") {
        await loadApplications(filter);
      }
    } finally {
      setBusyId(null);
    }
  }

  async function handleRejectSubmit(event: FormEvent<HTMLFormElement>, app: Application) {
    event.preventDefault();
    const cleanedReason = reason.trim();
    if (!cleanedReason) {
      setError("Укажите причину отклонения заявки.");
      return;
    }

    setBusyId(app.application_id);
    setError(null);
    setNotice(null);
    try {
      await api.rejectApplication(app.application_id, cleanedReason);
      setRejectingId(null);
      setReason("");
      setNotice(`Заявка «${app.name}» отклонена.`);
      await loadApplications(filter);
    } catch (err) {
      if (err instanceof ApiError && err.status === 401) {
        onUnauthorized();
        return;
      }
      setError(formatApiError(err));
      if (err instanceof ApiError && err.code === "invalid_state") {
        setRejectingId(null);
        await loadApplications(filter);
      }
    } finally {
      setBusyId(null);
    }
  }

  return (
    <section className="stack">
      <div className="toolbar">
        <div className="filters" role="tablist" aria-label="Фильтр заявок по состоянию">
          {STATE_FILTERS.map((item) => (
            <button
              key={item.value || "all"}
              type="button"
              role="tab"
              aria-selected={filter === item.value}
              className={`btn btn-tab ${filter === item.value ? "is-active" : ""}`}
              onClick={() => {
                setRejectingId(null);
                setReason("");
                setNotice(null);
                setFilter(item.value);
              }}
            >
              {item.label}
            </button>
          ))}
        </div>
        <button
          type="button"
          className="btn"
          disabled={loading}
          onClick={() => void loadApplications(filter)}
        >
          Обновить
        </button>
      </div>

      {notice && (
        <p className="alert alert-success" role="status">
          {notice}
        </p>
      )}
      {error && (
        <p className="alert alert-error" role="alert">
          {error}
        </p>
      )}

      {loading ? (
        <p className="muted">Загрузка заявок...</p>
      ) : applications.length === 0 ? (
        <div className="card">
          <p className="muted">Заявок с выбранным статусом нет.</p>
        </div>
      ) : (
        <div className="stack">
          {applications.map((app) => {
            const isPending = app.state === "pending";
            const isBusy = busyId === app.application_id;
            const isRejecting = rejectingId === app.application_id;
            return (
              <article key={app.application_id} className="card app-item">
                <div className="item-head">
                  <div>
                    <h2 className="item-title">{app.name}</h2>
                    <p className="muted small">Подана: {formatDate(app.created_at)}</p>
                  </div>
                  <span className={`badge badge-${app.state}`}>
                    {STATE_LABELS[app.state] ?? app.state}
                  </span>
                </div>
                <p className="item-desc">{app.description}</p>
                {app.rejection_reason && (
                  <p className="small">
                    <strong>Причина отклонения:</strong> {app.rejection_reason}
                  </p>
                )}
                {isPending && !isRejecting && (
                  <div className="actions">
                    <button
                      type="button"
                      className="btn btn-primary"
                      disabled={isBusy}
                      onClick={() => void handleApprove(app)}
                    >
                      Одобрить
                    </button>
                    <button
                      type="button"
                      className="btn btn-danger"
                      disabled={isBusy}
                      onClick={() => {
                        setError(null);
                        setRejectingId(app.application_id);
                        setReason("");
                      }}
                    >
                      Отклонить
                    </button>
                  </div>
                )}
                {isPending && isRejecting && (
                  <form
                    className="stack reject-form"
                    onSubmit={(e) => void handleRejectSubmit(e, app)}
                  >
                    <label className="field">
                      <span>Причина отклонения</span>
                      <textarea
                        rows={3}
                        maxLength={2000}
                        value={reason}
                        onChange={(e) => setReason(e.target.value)}
                        placeholder="Укажите причину отклонения заявки"
                        disabled={isBusy}
                        required
                      />
                    </label>
                    <div className="actions">
                      <button type="submit" className="btn btn-danger" disabled={isBusy}>
                        Подтвердить отклонение
                      </button>
                      <button
                        type="button"
                        className="btn"
                        disabled={isBusy}
                        onClick={() => {
                          setRejectingId(null);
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
