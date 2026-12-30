import { useCallback, useEffect, useState } from "react";

import { type AdminApi, type AdminSession, adminApi } from "./api";
import { ApplicationsPage } from "./components/ApplicationsPage";
import { ClientsPage } from "./components/ClientsPage";
import { LoginPage } from "./components/LoginPage";

type Section = "applications" | "clients";

function sectionFromPath(pathname: string): Section {
  return pathname === "/clients" || pathname.startsWith("/clients/") ? "clients" : "applications";
}

interface AppProps {
  api?: AdminApi;
}

export function App({ api = adminApi }: AppProps) {
  const [session, setSession] = useState<AdminSession | null>(null);
  const [checking, setChecking] = useState(true);
  const [section, setSection] = useState<Section>(() => sectionFromPath(window.location.pathname));

  useEffect(() => {
    const onPopState = () => setSection(sectionFromPath(window.location.pathname));
    window.addEventListener("popstate", onPopState);
    return () => window.removeEventListener("popstate", onPopState);
  }, []);

  const navigate = useCallback((next: Section) => {
    const targetPath = next === "clients" ? "/clients" : "/applications";
    if (window.location.pathname !== targetPath) {
      window.history.pushState(null, "", targetPath);
    }
    setSection(next);
  }, []);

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
            <nav className="nav-list" aria-label="Разделы администрирования">
              <button
                type="button"
                className={`nav-btn ${section === "applications" ? "is-active" : ""}`}
                aria-current={section === "applications" ? "page" : undefined}
                onClick={() => navigate("applications")}
              >
                Заявки
              </button>
              <button
                type="button"
                className={`nav-btn ${section === "clients" ? "is-active" : ""}`}
                aria-current={section === "clients" ? "page" : undefined}
                onClick={() => navigate("clients")}
              >
                Сервисы-пользователи
              </button>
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
        {section === "applications" ? (
          <>
            <h1>Заявки на регистрацию</h1>
            <ApplicationsPage api={api} onUnauthorized={handleUnauthorized} />
          </>
        ) : (
          <>
            <h1>Сервисы-пользователи</h1>
            <ClientsPage api={api} onUnauthorized={handleUnauthorized} />
          </>
        )}
      </main>
    </div>
  );
}
