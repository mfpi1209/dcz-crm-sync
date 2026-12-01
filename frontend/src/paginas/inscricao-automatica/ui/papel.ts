import { useMe } from "../../../me";

export const PAPEL_ADMIN = "inscricao_automatica_admin";

/** Admin vê as ações de admin; o servidor continua decidindo (proxy com permissão por papel). */
export function useAdmin(): boolean {
  const me = useMe();
  return !!me.data?.nav.paginas.includes(PAPEL_ADMIN);
}
