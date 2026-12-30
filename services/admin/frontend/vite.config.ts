import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// Локальная разработка проксирует /api на backend; браузер всегда общается только с backend.
export default defineConfig({
  plugins: [react()],
  server: {
    host: "127.0.0.1",
    port: 5174,
    proxy: { "/api": "http://127.0.0.1:8007" },
  },
  test: {
    environment: "jsdom",
    setupFiles: ["./tests/setup.ts"],
  },
});
