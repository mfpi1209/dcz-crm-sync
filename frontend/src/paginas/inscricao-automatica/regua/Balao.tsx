/** A mensagem como o aluno vê no WhatsApp. */
export function Balao({ cabecalho, texto, botao }: { cabecalho?: string; texto?: string; botao?: string }) {
  return (
    <figure aria-label="Prévia da mensagem" className="m-0 p-3 rounded-xl text-xs flex flex-col gap-2" style={{ background: "#DCF8C6", color: "#111B21", maxWidth: 380 }}>
      {cabecalho && <b className="text-sm">{cabecalho}</b>}
      <span className="whitespace-pre-wrap">{texto || "Este modelo não tem texto para mostrar."}</span>
      {botao && <span className="text-center font-semibold pt-2" style={{ borderTop: "1px solid #A9CF92", color: "#075E54" }}>{botao}</span>}
    </figure>
  );
}
