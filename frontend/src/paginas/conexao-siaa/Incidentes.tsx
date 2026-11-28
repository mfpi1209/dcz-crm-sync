import { Caixa, Cartao, Dica, LinhaAviso, Selo, SeloMapa } from "./comum";
import { data, ha, INC_ESTADOS } from "./formato";
import type { Incidentes as Dados } from "./tipos";

/** Incidentes e avisos (só leitura), como o csIncidentesRender da antiga. */
export function Incidentes({ d, erro, agora }: { d: Dados | undefined; erro: string | null; agora: number }) {
  let info = "Carregando…";
  const erros: string[] = [];
  if (erro) info = erro;
  else if (d) {
    const partes = [
      d.geracao_ativa ? "Geração de avisos ligada" : "Geração de avisos desligada (SIAA_AVISOS_INCIDENTES)",
      "destinatários: " + (d.destinatarios_configurados || []).join(", "),
    ];
    if (d.avaliado_em) partes.push("última avaliação " + data(d.avaliado_em) + " (" + (ha(d.avaliado_em, agora) || "—") + ")");
    if (d.ultima_sincronizacao) partes.push("última sincronização " + data(d.ultima_sincronizacao));
    info = partes.join(" · ");
    if (d.erro_api) erros.push(d.erro_api);
    if (d.erro_sincronizacao) erros.push(d.erro_sincronizacao);
    if (d.destinatarios_ausentes && d.destinatarios_ausentes.length) {
      erros.push(
        "Destinatário não encontrado no cadastro: " + d.destinatarios_ausentes.join(", ") + ". Nenhum aviso vai para outros usuários.",
      );
    }
  }
  const abertos = d?.abertos;
  let selo = null;
  if (d) {
    if (abertos === null || abertos === undefined) selo = <Selo tom="neutral">Sem leitura</Selo>;
    else if (abertos.length) selo = <Selo tom="bad">{abertos.length + " aberto" + (abertos.length > 1 ? "s" : "")}</Selo>;
    else selo = <Selo tom="ok">Nenhum incidente aberto</Selo>;
  }
  const avisos = d?.avisos;
  return (
    <Cartao titulo="Incidentes e avisos" icone="notifications_active" direita={selo}>
      <Dica className="mb-2">{info}</Dica>
      {erros.length > 0 && (
        <div className="mb-2">
          <Caixa tom="bad" papel="alert">
            {erros.join(" ")}
          </Caixa>
        </div>
      )}
      <div className="flex flex-col gap-1.5">
        {(abertos || []).map((i, n) => (
          <Caixa key={n} tom="bad">
            <b>{i.titulo}</b> — {i.modulo || "—"}
            <br />
            {i.motivo || ""}
            <br />
            <Dica>
              Desde {data(i.aberto_em)} ({ha(i.aberto_em, agora) || "—"})
            </Dica>
          </Caixa>
        ))}
      </div>
      <div className="overflow-x-auto mt-2">
        <table className="tabela-cartao">
          <thead>
            <tr>
              <th className="text-left">Aberto em</th>
              <th className="text-left">Incidente</th>
              <th className="text-left">Módulo</th>
              <th className="text-left">Situação</th>
              <th className="text-left">Aviso</th>
            </tr>
          </thead>
          <tbody>
            {!d ? (
              <LinhaAviso colunas={5} texto={erro ? erro : "Carregando…"} erro={!!erro} />
            ) : avisos === null || avisos === undefined ? (
              <LinhaAviso colunas={5} texto="Registro de avisos indisponível." />
            ) : !avisos.length ? (
              <LinhaAviso colunas={5} texto="Nenhum incidente registrado." />
            ) : (
              avisos.map((v, n) => (
                <tr key={n}>
                  <td>{data(v.aberto_em)}</td>
                  <td>
                    {v.titulo}
                    <Dica>{v.motivo || ""}</Dica>
                  </td>
                  <td>{v.modulo || "—"}</td>
                  <td>
                    <SeloMapa mapa={INC_ESTADOS} valor={v.estado} vazio="—" />
                    {v.recuperado_em && <Dica>em {data(v.recuperado_em)}</Dica>}
                    {v.fora_da_api && <Dica>A API não lista mais este incidente; verificar.</Dica>}
                  </td>
                  <td>{v.tem_aviso ? v.lidos + " de " + v.destinatarios + " leram" : "—"}</td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </Cartao>
  );
}
