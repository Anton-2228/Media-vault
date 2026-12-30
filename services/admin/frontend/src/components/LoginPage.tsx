import { type FormEvent, useState } from "react";

import { type AdminApi, type AdminSession, formatApiError } from "../api";

interface LoginPageProps {
  api: AdminApi;
  onSuccess: (session: AdminSession) => void;
}

// Экран входа администратора. Пароль хранится только в локальном состоянии формы.
export function LoginPage({ api, onSuccess }: LoginPageProps) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const cleanedUsername = username.trim();
    if (!cleanedUsername || !password) {
      setError("Введите имя пользователя и пароль.");
      return;
    }

    setSubmitting(true);
    setError(null);
    try {
      const session = await api.login(cleanedUsername, password);
      setPassword("");
      onSuccess(session);
    } catch (err) {
      setPassword("");
      setError(formatApiError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <main className="login-shell">
      <section className="card login-card">
        <h1>Media Vault</h1>
        <p className="muted">Вход в сервис администрирования</p>
        <form onSubmit={handleSubmit} className="stack">
          <label className="field">
            <span>Имя пользователя</span>
            <input
              name="username"
              type="text"
              autoComplete="username"
              value={username}
              onChange={(e) => setUsername(e.target.value)}
              disabled={submitting}
              required
            />
          </label>
          <label className="field">
            <span>Пароль</span>
            <input
              name="password"
              type="password"
              autoComplete="current-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              disabled={submitting}
              required
            />
          </label>
          {error && (
            <p className="alert alert-error" role="alert">
              {error}
            </p>
          )}
          <button type="submit" className="btn btn-primary" disabled={submitting}>
            {submitting ? "Выполняется вход..." : "Войти"}
          </button>
        </form>
      </section>
    </main>
  );
}
