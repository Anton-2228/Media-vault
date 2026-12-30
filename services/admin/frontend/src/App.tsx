import { useCallback, useEffect, useState } from "react";

import { type AdminApi, type AdminSession, adminApi } from "./api";
import { ApplicationsPage } from "./components/ApplicationsPage";
import { LoginPage } from "./components/LoginPage";

interface AppProps {
  api?: AdminApi;
}

export function App({ api = adminApi }: AppProps) {
  const [session, setSession] = useState<AdminSession | null>(null);
  const [checking, setChecking] = useState(true);

  useEffect(() => {
    let cancelled = false;
    api
      .getSession()
      .then((current) => {
        if (!cancelled) setSession(current);
      })
      .catch(() => {
        if (!cancelled) setSession(null);
      })
      .finally(() => {
        if (!cancelled) setChecking(false);
      });
    return () => {
      cancelled = true;
    };
  }, [api]);

  const handleUnauthorized = useCallback(() => {
    setSession(null);
  }, []);

  async function handleLogout() {
    await api.logout().catch(() => undefined);
    setSession(null);
  }

  if (checking) {
    return (
      <main className="login-shell">
        <p className="muted">Проверка сессии...</p>
      </main>
    );
  }

  if (!session) {
    return <LoginPage api={api} onSuccess={setSession} />;
  }

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="topbar-inner">
          <div className="topbar-brand">
            <strong>Media Vault</strong>
            <nav aria-label="Разделы администрирования">
              <span className="nav-active">Заявки</span>
            </nav>
          </div>
          <div className="topbar-user">
            <span className="muted small">{session.username}</span>
            <button type="button" className="btn" onClick={() => void handleLogout()}>
              Выйти
            </button>
          </div>
        </div>
      </header>
      <main className="content">
        <h1>Заявки на регистрацию</h1>
        <ApplicationsPage api={api} onUnauthorized={handleUnauthorized} />
      </main>
    </div>
  );
}
