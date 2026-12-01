/** Data/hora curta no fuso do navegador (como `fmt.quando` da tela atual). */
export function quando(iso?: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "—";
  return d.toLocaleString("pt-BR", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

export function ha(iso?: string | null): string {
  if (!iso) return "nunca";
  const s = Math.round((Date.now() - Date.parse(iso)) / 1000);
  if (Number.isNaN(s)) return "—";
  if (s < 60) return `há ${s}s`;
  if (s < 3600) return `há ${Math.round(s / 60)} min`;
  if (s < 86400) return `há ${Math.round(s / 3600)} h`;
  return `há ${Math.round(s / 86400)} d`;
}

export function hora(iso?: string | null): string {
  return iso ? new Date(iso).toLocaleTimeString("pt-BR") : "—";
}

/** Só links https (o serviço devolve URLs de terceiros: nunca javascript: nem http). */
export function linkSeguro(u: unknown): string | null {
  return typeof u === "string" && /^https:\/\//i.test(u) ? u : null;
}
