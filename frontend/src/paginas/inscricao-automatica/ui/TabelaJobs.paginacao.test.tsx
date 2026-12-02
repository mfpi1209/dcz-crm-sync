import { afterEach, describe, expect, it } from "vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { TabelaJobs } from "./TabelaJobs";
import type { Job } from "../tipos";

const jobs = Array.from({ length: 23 }, (_, i) => ({ id: `J${String(i + 1).padStart(6, "0")}`, status: "sucesso", origem: "crm1", criadoEm: "2026-12-01T12:00:00Z", resumo: { forma: "Vestibular Múltipla Escolha" } }) as unknown as Job);
const acomp = { ok: true, porJob: {} };

afterEach(cleanup);

describe("paginação da tabela de inscrições", () => {
  it("mostra 20 por página e navega", () => {
    render(<TabelaJobs jobs={jobs} acomp={acomp} />);
    expect(screen.getByText("1–20 de 23")).toBeTruthy();
    expect(screen.getByText("Página 1 de 2")).toBeTruthy();
    expect(screen.queryByText(/J000021/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Próxima" }));
    expect(screen.getByText("21–23 de 23")).toBeTruthy();
    expect(screen.getAllByText(/J000021/).length).toBeGreaterThan(0);
    expect((screen.getByRole("button", { name: "Próxima" }) as HTMLButtonElement).disabled).toBe(true);
  });
  it("sem paginação quando cabe numa página", () => {
    render(<TabelaJobs jobs={jobs.slice(0, 5)} acomp={acomp} porPagina={8} />);
    expect(screen.queryByRole("navigation", { name: "Páginas das inscrições" })).toBeNull();
  });
});
