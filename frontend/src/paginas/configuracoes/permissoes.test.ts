import { describe, expect, it } from "vitest";
import {
  CATEGORY_PRESETS,
  DISPARADOR_WHATSAPP_CHILDREN,
  montarSecoes,
  rotuloCurto,
  slugDoGrupo,
  slugsNaOrdem,
} from "./permissoes";

describe("permissoes", () => {
  it("só mostra páginas que o servidor devolveu, na ordem dos grupos, e põe o resto em Outras", () => {
    const secoes = montarSecoes(["logs", "dashboard", "repasse", "nova_pagina", "search"]);
    expect(secoes.map((s) => s.label)).toEqual([null, "Operação", "Sistema", null]);
    expect(slugsNaOrdem(secoes)).toEqual(["dashboard", "search", "repasse", "logs", "nova_pagina"]);
    expect(secoes[3].grupos[0].label).toBe("Outras");
  });

  it("o Disparador leva os filhos junto do mestre, na ordem fixa, e filho sem mestre não aparece", () => {
    const todas = ["disparador_whatsapp", "disparador_whatsapp_regras", "disparador_whatsapp_painel"];
    const ordem = slugsNaOrdem(montarSecoes(todas));
    expect(ordem).toEqual(["disparador_whatsapp", "disparador_whatsapp_painel", "disparador_whatsapp_regras"]);
    expect(slugsNaOrdem(montarSecoes(["disparador_whatsapp_painel"]))).toEqual([]);
    expect(DISPARADOR_WHATSAPP_CHILDREN).toHaveLength(10);
  });

  it("rótulo curto tira o prefixo do Disparador; slug do grupo sem acento", () => {
    expect(rotuloCurto("disparador_whatsapp_meu_painel")).toBe("Meu Painel");
    expect(rotuloCurto("pagina_sem_rotulo")).toBe("pagina_sem_rotulo");
    expect(slugDoGrupo("Premiações Internas")).toBe("premiacoes-internas");
    expect(slugDoGrupo("Sistema — CRM")).toBe("sistema-crm");
  });

  it("presets das sete categorias", () => {
    expect(Object.keys(CATEGORY_PRESETS)).toHaveLength(7);
    for (const c of ["Acadêmico", "Comercial", "Marketing", "Suporte Comercial", "Supervisor Acadêmico", "Supervisor Comercial", "TI"]) {
      expect(CATEGORY_PRESETS[c]).toBeTruthy();
    }
    expect(CATEGORY_PRESETS.Comercial).toHaveLength(10);
    expect(CATEGORY_PRESETS["Supervisor Comercial"]).not.toContain("atualizar_preco");
    expect(CATEGORY_PRESETS.TI).toEqual(["dashboard", "search", "avisos", "chamados_ti", "meus_chamados_ti"]);
  });
});
