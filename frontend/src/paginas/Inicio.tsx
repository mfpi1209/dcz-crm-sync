import { Link, Navigate } from "react-router-dom";
import { useMe } from "../me";
import { item } from "../menu";
import { NOMES_TELAS_NOVAS } from "../telas";

/**
 * Página inicial do /app/. Desde a troca do painel (04/12/2026), quem entra vai direto para a sua
 * página inicial (a mesma do painel antigo) quando ela está no front novo. Se a inicial ficou no
 * painel antigo (Atualizar Preço, Simulador), mostra o atalho para ela e as telas da pessoa.
 */
export function Inicio() {
  const me = useMe();
  if (!me.data) return null;
  const inicial = me.data.nav.pagina_inicial;
  if (NOMES_TELAS_NOVAS.has(inicial)) return <Navigate to={`/${inicial}`} replace />;

  const permitidas = new Set(me.data.nav.paginas);
  const novas = [...NOMES_TELAS_NOVAS].filter((p) => permitidas.has(p)).map((p) => item(p, NOMES_TELAS_NOVAS));
  const atalho = item(inicial, NOMES_TELAS_NOVAS);

  return (
    <div className="max-w-3xl flex flex-col gap-6">
      <h1 className="text-2xl">Olá, {me.data.display_name || me.data.username}</h1>

      <p className="text-sm">
        <a className="underline text-primary" href={atalho.href}>
          Ir para {atalho.titulo}
        </a>
      </p>

      {novas.length > 0 && (
        <section className="cartao p-5">
          <h2 className="text-base">Suas telas</h2>
          <ul className="mt-3 flex flex-col gap-1">
            {novas.map((i) => (
              <li key={i.pagina}>
                <Link to={`/${i.pagina}`} className="item-menu">
                  {i.titulo}
                </Link>
              </li>
            ))}
          </ul>
        </section>
      )}
    </div>
  );
}
