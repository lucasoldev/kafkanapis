# SDD 005 — Graphical Control Interface

**Concluída e validada no Windows.** O diagnóstico descreve o protótipo original.

## Diagnóstico

O protótipo `tests/pyqt-test.py` já organiza nove módulos locais em uma tabela com ações individuais. Ele fixa o caminho do Python, abre terminais via shell e tenta identificar processos por nome ou título de janela com `tasklist` e `taskkill`. Isso dificulta distinguir processos da interface de processos externos. Consultas síncronas e `time.sleep()` bloqueiam a janela. A interface não acompanha a saída dos módulos nem confirma o término antes de reiniciar.

## Objetivo

Finalizar o painel PyQt6 para Windows nativo. Permitir iniciar, observar, parar e reiniciar cada processo local da sessão, inclusive Faker e Public APIs com Raspberry Pi e Pi-hole desconectados. O WSL continua como ambiente de desenvolvimento.

## Escopo

- Reaproveitar a tabela e o mapeamento dos producers 2–5 e consumers 1–5. Exibir código, controles e mensagens da interface em inglês.
- Gerenciar somente processos iniciados pela própria janela. O estado descreve o processo local, sem inferir a saúde do Kafka, PostgreSQL ou das fontes externas.
- Manter os módulos, comandos e garantias das SDDs anteriores. Não controlar o producer remoto, procurar processos externos, iniciar serviços Docker ou alterar a infraestrutura. Sem frameworks web, dashboards ou novos serviços.

## Tarefas

- [x] Transformar o protótipo em um módulo executável do projeto. Usar um `QProcess` por módulo, `sys.executable`, argumentos separados `-u -m <módulo>`, diretório de trabalho na raiz e saída UTF-8. Dispensar shell, caminhos fixos e varredura de processos.
- [x] Ligar `Start`, `Stop` e `Restart` aos sinais de início, erro e término. Exibir `Stopped`, `Starting`, `Running`, `Stopping` e `Failed`. Bloquear ações incompatíveis durante transições e iniciar a substituição somente após o término anterior.
- [x] Exibir stdout e stderr identificados por módulo, erros de inicialização e códigos de saída. Limitar o histórico em memória e manter a janela responsiva sem esperas bloqueantes.
- [x] Implementar e validar no Windows uma solicitação cooperativa de parada que permita aos scripts liberar recursos. Usar temporizador assíncrono e, se o prazo expirar, encerrar somente o filho correspondente e registrar a intervenção. Ao fechar a janela, cancelar reinícios pendentes e aguardar o término dos filhos sem bloquear a interface.
- [x] Testar com processos locais descartáveis. Documentar no README a instalação das dependências gráficas em ambiente virtual nativo do Windows, a execução pelo PowerShell e os pré-requisitos dos fluxos 4 e 5.

## Critérios de aceitação

- [x] Seguindo o README no Windows, o painel abre sem WSL ou dispositivos remotos, lista os nove módulos parados e não inicia processos ou consultas de rede automaticamente.
- [x] Com Kafka, PostgreSQL, tópicos e catálogo preparados, é possível operar os pares Faker e Public APIs de forma independente. Usar respostas HTTP simuladas nos testes isolados. Uma falha de outro módulo não impede o uso dos demais.
- [x] Cliques rápidos ou repetidos não criam duas instâncias do mesmo módulo na sessão. `Restart` substitui o processo uma única vez. Falhas de início e saídas inesperadas ficam visíveis e permitem nova tentativa.
- [x] Logs simultâneos, incluindo acentos e erros, aparecem no painel sem congelar a janela. O histórico permanece limitado.
- [x] `Stop` e o fechamento da janela permitem a limpeza normal dos filhos cooperativos. Um filho que não responde é encerrado após o prazo. Nenhum filho fica órfão ou reinicia durante o fechamento. Uma instância do mesmo módulo aberta fora do painel continua em execução.
- [x] Os testes anteriores continuam passando. Registrar separadamente os resultados automatizados e a validação nativa no Windows, incluindo o encerramento dos processos.

## Implementação e validação

- O [painel](../../../src/control_panel.py) executa os módulos pelo interpretador da sessão. O [processo auxiliar](../../../src/panel_worker.py) recebe a solicitação de parada pela entrada padrão e aciona o tratamento de Ctrl+C. No Windows, um Job Object exclusivo por execução permite encerrar o interpretador após 15 segundos, mesmo quando o ambiente virtual usa um processo intermediário.
- **Testes automatizados.** Os 47 testes selecionados passaram no Windows com Python 3.13 e no WSL com Python 3.12. Os cinco testes do painel cobrem reinício, cliques repetidos, saída voluntária e forçada, isolamento de processo externo, fechamento durante transições, logs, recuperação de falhas e prévia do Faker. O teste de parada forçada usa um prazo reduzido.
- **Windows nativo.** PyQt6 6.9.1, instalação em ambiente virtual e `pip check` validados. Na [janela em execução](control-panel.png), iniciei os dois pares Faker e Public APIs com Kafka e PostgreSQL descartáveis e HTTP simulado em localhost. Confirmei gravações nos dois bancos. Fechar a janela encerrou os quatro processos com código 0, sem parada forçada.
- O painel não acessou Raspberry Pi ou Pi-hole. Os processos que dependem desses equipamentos não foram validados com fontes reais. A [instalação pelo PowerShell](../../../README.md#windows-control-panel) mantém o ambiente virtual do Windows separado do WSL.
