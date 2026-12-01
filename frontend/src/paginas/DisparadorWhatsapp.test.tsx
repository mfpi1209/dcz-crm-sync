import { cleanup, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { abrirTela, json } from "../testeTela";

vi.mock("../rastreio", () => ({ registrarAcesso: vi.fn() }));

const URL_IFRAME =
  "https://disp.example/?theme=dark&consultor=ana%40x.com&consultor_nome=Ana&role=viewer&categoria=Acad%C3%AAmico&abas_permitidas=bases%7Cregras";

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
});

function abrir(resposta = () => json({ url: URL_IFRAME }), admin = true, paginas?: string[]) {
  return abrirTela(
    "disparador_whatsapp",
    (c) => (c.url === "/api/disparador-whatsapp/url" ? resposta() : undefined),
    admin,
    paginas,
  );
}

describe("Disparador WhatsApp", () => {
  it("busca a URL uma vez e põe no src do iframe", async () => {
    const ch = abrir();
    const quadro = (await screen.findByTitle("Disparador WhatsApp")) as HTMLIFrameElement;
    expect(quadro.getAttribute("src")).toBe(URL_IFRAME);
    expect(ch.filter((c) => c.url === "/api/disparador-whatsapp/url").map((c) => c.metodo)).toEqual(["GET"]);
  });

  it("iframe com os mesmos atributos da tela antiga", async () => {
    abrir();
    const quadro = await screen.findByTitle("Disparador WhatsApp");
    expect(quadro.getAttribute("allow")).toBe("clipboard-read; clipboard-write; downloads");
    expect(quadro.getAttribute("referrerpolicy")).toBe("no-referrer-when-downgrade");
  });

  it("Recarregar recria o iframe sem buscar a URL de novo", async () => {
    const ch = abrir();
    const antes = await screen.findByTitle("Disparador WhatsApp");
    fireEvent.click(screen.getByRole("button", { name: "Recarregar" }));
    await waitFor(() => expect(screen.getByTitle("Disparador WhatsApp")).not.toBe(antes));
    expect(screen.getByTitle("Disparador WhatsApp").getAttribute("src")).toBe(URL_IFRAME);
    expect(ch.filter((c) => c.url === "/api/disparador-whatsapp/url")).toHaveLength(1);
  });

  it("mostra o erro do servidor e não mostra iframe", async () => {
    abrir(() => json({ error: "Falha ao montar a URL" }, 500));
    expect(await screen.findByRole("alert")).toBeTruthy();
    expect(screen.getByRole("alert").textContent).toContain("Falha ao montar a URL");
    expect(screen.queryByTitle("Disparador WhatsApp")).toBeNull();
  });

  it("sem a página no /api/me, não abre e não chama a API", async () => {
    const ch = abrir(() => json({ url: URL_IFRAME }), false, ["dashboard"]);
    expect(await screen.findByText("Tela não encontrada")).toBeTruthy();
    expect(ch.some((c) => c.url === "/api/disparador-whatsapp/url")).toBe(false);
  });
});
