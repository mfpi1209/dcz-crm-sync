import { useCallback, useEffect, useRef, useState } from "react";
import type { Aviso } from "../../../fixadas";
import { Toast } from "../../../componentes/Toast";

const TEMPO_MS = 5000;

/** Toast do módulo: `mostrar` abre, some sozinho; `toast` é o elemento a renderizar na tela. */
export function usarAviso() {
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const timer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);
  useEffect(() => () => clearTimeout(timer.current), []);
  const fechar = useCallback(() => setAviso(null), []);
  const mostrar = useCallback((tipo: Aviso["tipo"], texto: string) => {
    clearTimeout(timer.current);
    setAviso({ tipo, texto });
    timer.current = setTimeout(() => setAviso(null), TEMPO_MS);
  }, []);
  return { mostrar, toast: <Toast aviso={aviso} onFechar={fechar} /> };
}
