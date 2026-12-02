import { Selo } from "../Selo";
import type { MotorSaude } from "../tipos";
import { NOME_MOTOR, ha } from "../ui/formato";

/** Cartão de um motor (HTTP ou Playwright) com disponibilidade e acerto recente. */
export function CartaoMotor({
  nome,
  posicao,
  habilitado,
  s,
  carregados,
  admin,
  recolocando,
  onRecolocar,
}: {
  nome: string;
  posicao: number;
  habilitado: boolean;
  s?: MotorSaude;
  carregados: string[] | null;
  admin: boolean;
  recolocando: boolean;
  onRecolocar: (motor: string) => void;
}) {
  const m = s ?? {};
  const fora = m.available === false;
  // Habilitado na configuração, mas o serviço subiu sem ele (ex.: ORQ_ENGINES=api).
  const ausente = !!carregados && !carregados.includes(nome);
  const selo = !habilitado ? (
    <Selo tom="neutro">Desabilitado</Selo>
  ) : ausente ? (
    <Selo tom="neutro">Não carregado no serviço</Selo>
  ) : fora ? (
    <Selo tom="erro">Fora de rotação</Selo>
  ) : (
    <Selo tom="ok">Disponível</Selo>
  );
  const papel = !habilitado
    ? "Desabilitado na configuração"
    : ausente
      ? "O serviço subiu sem este motor (ORQ_ENGINES)"
      : posicao === 0
        ? "Executa primeiro"
        : "Contingência";
  const nomeMotor = NOME_MOTOR[nome] ?? nome;
  return (
    <article className="cartao p-4" aria-label={`Motor ${nomeMotor}`}>
      <div className="flex items-start justify-between gap-2">
        <div className="flex items-center gap-3">
          <span className="insa-motor-icone" aria-hidden>
            <span className="material-symbols-outlined">{nome === "browser" ? "web" : "bolt"}</span>
          </span>
          <div>
            <strong style={{ color: "var(--text-primary)" }}>{nomeMotor}</strong>
            <small className="block" style={{ color: "var(--text-muted)" }}>{papel}</small>
          </div>
        </div>
        {selo}
      </div>
      <dl className="grid grid-cols-[1fr_auto] gap-x-3 gap-y-1.5 mt-4 pt-3 text-sm border-t" style={{ borderColor: "var(--border-subtle)" }}>
        <dt style={{ color: "var(--text-muted)" }}>Acerto recente</dt>
        <dd className="tabular-nums">
          {m.runs ? `${Math.round((m.score || 0) * 100)}% em ${m.runs} execuções` : "sem execuções ainda"}
        </dd>
        <dt style={{ color: "var(--text-muted)" }}>Falhas técnicas seguidas</dt>
        <dd className="tabular-nums">{m.consecutiveFails || 0}</dd>
        <dt style={{ color: "var(--text-muted)" }}>Último sucesso</dt>
        <dd>{m.lastSuccessAt ? ha(m.lastSuccessAt) : "nunca"}</dd>
      </dl>
      {fora && (
        <div className="flex items-center justify-between gap-2 mt-3">
          <small style={{ color: "var(--text-muted)" }}>Saiu após falhas seguidas; volta sozinho depois do intervalo.</small>
          {admin && (
            <button type="button" className="controle" disabled={recolocando} onClick={() => onRecolocar(nome)}>
              Recolocar em rotação
            </button>
          )}
        </div>
      )}
    </article>
  );
}
