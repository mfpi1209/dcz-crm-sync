import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { ConfirmarAcao as Confirmar } from "./ConfirmarAcao";

afterEach(cleanup);

describe("Confirmar", () => {
  it("é um diálogo modal nomeado, com o foco no botão seguro", () => {
    render(<Confirmar titulo="Apagar?" texto="Isto não volta." acao="Apagar" onConfirmar={() => undefined} onCancelar={() => undefined} />);
    const d = screen.getByRole("dialog", { name: "Apagar?" });
    expect(d.getAttribute("aria-modal")).toBe("true");
    expect(d.getAttribute("aria-describedby")).toBeTruthy();
    expect(document.activeElement).toBe(screen.getByRole("button", { name: "Voltar" }));
  });

  it("Tab fica preso dentro do diálogo", () => {
    render(<Confirmar titulo="T" texto="x" acao="Ok" onConfirmar={() => undefined} onCancelar={() => undefined} />);
    const ok = screen.getByRole("button", { name: "Ok" });
    ok.focus();
    fireEvent.keyDown(ok, { key: "Tab" });
    expect(document.activeElement).toBe(screen.getByRole("button", { name: "Voltar" }));
    fireEvent.keyDown(screen.getByRole("button", { name: "Voltar" }), { key: "Tab", shiftKey: true });
    expect(document.activeElement).toBe(ok);
  });

  it("erro devolvido mantém o diálogo aberto e é anunciado", async () => {
    const fechar = vi.fn();
    render(<Confirmar titulo="T" texto="x" acao="Ok" onConfirmar={() => "Falhou no serviço"} onCancelar={fechar} />);
    fireEvent.click(screen.getByRole("button", { name: "Ok" }));
    expect((await screen.findByRole("alert")).textContent).toBe("Falhou no serviço");
    expect(fechar).not.toHaveBeenCalled();
  });

  it("sucesso fecha; Esc cancela", async () => {
    const fechar = vi.fn();
    render(<Confirmar titulo="T" texto="x" acao="Ok" onConfirmar={() => undefined} onCancelar={fechar} />);
    fireEvent.keyDown(screen.getByRole("dialog"), { key: "Escape" });
    expect(fechar).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole("button", { name: "Ok" }));
    await waitFor(() => expect(fechar).toHaveBeenCalledTimes(2));
  });
});
