import { describe, expect, it } from "vitest";
import { jsonDoN8n } from "./n8n";

const resp = (corpo: string) => new Response(corpo, { status: 200 });

describe("jsonDoN8n", () => {
  it("corpo em branco (o n8n sem resultado) vira o valor vazio", async () => {
    expect(await jsonDoN8n(resp(""), [])).toEqual([]);
    expect(await jsonDoN8n(resp("  \n"), {})).toEqual({});
  });
  it("JSON normal passa", async () => {
    expect(await jsonDoN8n(resp('[{"a":1}]'), [])).toEqual([{ a: 1 }]);
  });
  it("texto que não é JSON continua sendo erro, com o começo da resposta", async () => {
    await expect(jsonDoN8n(resp("<html>erro</html>"), [])).rejects.toThrow(/não retornou JSON válido[\s\S]*<html>erro<\/html>/);
  });
});
