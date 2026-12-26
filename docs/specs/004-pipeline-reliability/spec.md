# SDD 004 — Extend Reliability Across Pipelines

**Concluída em ambiente descartável.** O diagnóstico descreve o estado inicial.

## Diagnóstico

Nos fluxos 1–4, os consumers usam confirmação automática de offsets e compartilham o grupo normal com `--test`. As gravações SQL não registram a identidade do evento. Uma falha pode deixar o offset adiantado ou causar duplicação na retomada. Em API Ideas, uma mensagem pode gerar várias linhas.

Falta preparar explicitamente os dez tópicos desses fluxos. Há chamadas a `flush()` sem limite explícito, e API Logs avança `nextID` após enfileirar o lote, antes de confirmar sua entrega. O producer do Raspberry usa `kafka-python`. Os demais usam `confluent_kafka`.

## Objetivo

Aplicar aos quatro fluxos a preparação de tópicos, o encerramento controlado e o processamento *at-least-once* com gravação idempotente no PostgreSQL, preservando as regras de coleta e os contratos existentes.

## Escopo e decisões

| Fluxo | Tópicos padrão | Unidade de identidade |
|---|---|---|
| Pi-hole Local Logs | `pi-hole.logs.file` | Uma linha coletada, mesmo que o texto se repita |
| Pi-hole API Logs | `pi-hole.logs.api.{dnsmasq,ftl,webserver}` | Uma entrada por origem, mesmo com timestamps iguais |
| Pi-hole API Ideas | `pi-hole.ideas.{network-devices,top-clients,upstreams,ftl-status,queries}` | Uma mensagem de métricas com todas as suas linhas |
| Public APIs | `public-apis.results` para instalações novas | Um resultado por chamada, mesmo com respostas iguais |

Usar pontos entre segmentos e hífens dentro deles. Respeitar os nomes configurados, inclusive `PUBLIC_APIS_TOPIC=public_apis_results` em instalações existentes. Preparar, publicar e consumir pelo mesmo nome efetivo. Não renomear tópicos nem transferir históricos ou offsets.

Gerar um UUID em `event_id` por evento e preservá-lo nas tentativas de envio. Para mensagens sem o campo, usar tópico, partição e offset. Uma nova coleta ou republicação legada em outro offset não tem identidade compartilhada garantida. Não deduplicar por conteúdo nem alterar cursores, filtros, intervalos ou transformações de negócio.

## Tarefas

- [x] Reutilizar a preparação do Faker com `AdminClient`, mantendo seu comando disponível. Criar só tópicos ausentes, verificar líderes com prazo limitado e informar falhas. Conferir a correspondência entre as configurações local e do Raspberry.
- [x] Tratar fila cheia, falhas e entregas pendentes com os clientes atuais. Limitar esperas e encerrar clientes, conexões e o processo `tail` em Ctrl+C ou erro. Em API Logs, só avançar o cursor da origem após confirmar o lote. Preservar a regra de cálculo de `nextID`.
- [x] Reutilizar a validação de identidade e registrar a chave em tabela de controle no banco de cada fluxo. Gravar a chave e todas as linhas da mensagem na mesma transação, sem commits intermediários. Em conflito, ignorar a repetição. Em falha, reverter a transação.
- [x] Manter grupos normais e confirmar sincronamente o próximo offset apenas após commit SQL, inclusive em reentregas reconhecidas. Parar em erro de processamento ou confirmação. Isolar os grupos de prévia e impedir gravações e commits de offsets em `--test`.
- [x] Compartilhar apenas a lógica repetida, sem criar uma estrutura genérica para os pipelines. Atualizar testes, README e comandos com a preparação, a retomada, os limites da deduplicação e os acessos externos de `--test`.

## Critérios de aceitação

- [x] Em Kafka descartável sem criação automática, executar a preparação duas vezes mantém os mesmos dez tópicos dos fluxos 1–4. Todos os consumers iniciam antes dos producers sem erro de tópico. Configurações legadas e o fluxo Faker continuam funcionando.
- [x] Nos quatro fluxos, repetir um UUID em offsets diferentes ou reler uma posição legada não duplica dados. Eventos distintos com conteúdo igual são preservados. Interromper entre commits e reiniciar avança o offset sem repetir as linhas.
- [x] Uma falha SQL reverte a chave e as linhas da mensagem, sem avançar o offset. Em API Ideas, falhar no meio de uma lista não deixa linhas parciais. A prévia não altera o banco nem os offsets normais.
- [x] Com Kafka indisponível, os producers informam falhas ou pendências e encerram dentro dos limites documentados. Falha de entrega em API Logs não avança o cursor do lote. Os consumers ociosos encerram e liberam recursos.
- [x] Testes offline e integração com dados sintéticos em Kafka e PostgreSQL descartáveis cobrem os cenários acima. Registrar separadamente o que foi simulado e o que depende de equipamento real.

## Limites da validação

Simular arquivo de log, HTTP e SSH. Acompanhar o arquivo real com permissões do serviço e validar a conectividade do producer remoto dependem do Raspberry Pi. Autenticação, paginação e formatos reais das respostas dependem do Pi-hole. A leitura de uptime por SSH exige o host real. Alterar apenas a cópia local em `raspberry-files/`, sem acessar ou modificar o dispositivo.

Preservar dados, tabelas, volumes, tópicos e serviços existentes. Sem mudanças na GUI, novos serviços ou dependências adicionais.

## Resultados

- Passaram 42 testes offline e as verificações do Ruff. O [README](../../../README.md#reliability-for-flows-14) descreve a preparação e os limites de entrega.
- Em Kafka com criação automática desativada e PostgreSQL descartáveis, preparei duas vezes os dez tópicos. Validei separadamente os nomes antigo e novo de Public APIs e o fluxo Faker.
- Os quatro consumers retomaram após interrupção entre commits sem duplicar gravações, inclusive com mensagens legadas. Eventos com novos IDs foram preservados. As prévias mantiveram os dados e os offsets normais.
- Uma restrição SQL na segunda linha de API Ideas reverteu o lote e a chave. Após remover a causa da falha, a retomada gravou as duas linhas e confirmou o offset.
- O producer de arquivo usou um log sintético local. Simulei as fontes HTTP e SSH e verifiquei a entrega e o consumo nos dez tópicos com Kafka real. Sem broker, o cliente local informou a pendência e encerrou cerca de 2 segundos após Ctrl+C. O cliente do arquivo sinalizou indisponibilidade na conexão.
- Removi o ambiente temporário. Os testes físicos descritos acima não foram executados.
