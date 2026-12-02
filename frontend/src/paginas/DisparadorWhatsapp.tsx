import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../api";
import { FerramentaIframe } from "./ferramentas/FerramentaIframe";

/**
 * Disparador WhatsApp (página `disparador_whatsapp`). Como na tela antiga, é um iframe para o app
 * externo. A URL (usuário, categoria, consultores e abas permitidas) é montada no servidor pela mesma
 * função do partial antigo: `GET /api/disparador-whatsapp/url`, lida uma vez ao abrir.
 */
export function DisparadorWhatsapp() {
  const [versao, setVersao] = useState(0);
  const url = useQuery({
    queryKey: ["disparador-whatsapp-url"],
    queryFn: () => api<{ url: string }>("/api/disparador-whatsapp/url"),
    staleTime: Infinity,
    refetchOnWindowFocus: false,
  });

  return (
    <div className="flex flex-col h-full w-full">
      <div className="flex items-center justify-between gap-3 px-4 md:px-6 pt-2 pb-1">
        <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
          Acadêmico · Disparador WhatsApp
        </p>
        <button
          type="button"
          onClick={() => setVersao((v) => v + 1)}
          disabled={!url.data}
          title="Recarregar"
          className="botao-texto"
        >
          Recarregar
        </button>
      </div>
      <div className="flex-1 min-h-0">
        {url.isPending && (
          <p role="status" className="p-6 text-sm" style={{ color: "var(--text-muted)" }}>
            Carregando…
          </p>
        )}
        {url.isError && (
          <p role="alert" className="m-6 text-sm" style={{ color: "var(--negativo)" }}>
            {url.error.message}
          </p>
        )}
        {url.data && (
          <FerramentaIframe
            key={versao}
            titulo="Disparador WhatsApp"
            url={url.data.url}
            allow="clipboard-read; clipboard-write; downloads"
            referrerPolicy="no-referrer-when-downgrade"
          />
        )}
      </div>
    </div>
  );
}
