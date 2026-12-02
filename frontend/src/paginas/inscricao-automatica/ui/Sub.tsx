/** Linha pequena abaixo de um valor de tabela (CPF, polo, nº do pedido). */
export function Sub({ children }: { children?: string | null }) {
  if (!children) return null;
  return (
    <span className="block text-[0.72rem]" style={{ color: "var(--text-muted)" }}>
      {children}
    </span>
  );
}
