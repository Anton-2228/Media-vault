// Вспомогательное форматирование дат для экранов сервиса администрирования.

export function formatDate(iso: string): string {
  const parsed = new Date(iso);
  return Number.isNaN(parsed.getTime())
    ? iso
    : parsed.toLocaleString("ru-RU", { dateStyle: "short", timeStyle: "short" });
}
