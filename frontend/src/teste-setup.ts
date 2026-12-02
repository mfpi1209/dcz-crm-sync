import { configure } from "@testing-library/react";

// Com a suíte inteira em paralelo o jsdom fica lento e o timeout padrão de 1 s do
// findBy*/waitFor estoura sem motivo. 5 s vale para todos os testes, sem mexer nas asserções.
configure({ asyncUtilTimeout: 5000 });
