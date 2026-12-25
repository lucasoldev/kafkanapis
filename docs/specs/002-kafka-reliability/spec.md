# SDD 002 — Kafka Topic Management and Processing Reliability

**Concluída no fluxo Faker.** O diagnóstico descreve o estado anterior à implementação.

## Diagnóstico

- Na validação manual, coexistiam `fake-data.person` e `fake_data_person`. O código atual usa `fake-data.<pacote>` nos dez tópicos de `faker_packages.json` e repete os nomes em `PACKAGE_COLUMNS` no consumer. A origem da variante com sublinhados é desconhecida.
- O consumer assina os dez tópicos de uma vez. O producer escolhe um pacote aleatório a cada cinco segundos. Sem criação explícita, o consumer pode receber `UNKNOWN_TOPIC_OR_PART` enquanto faltam tópicos.
- O producer chama `flush()` após cada envio, sem limite explícito de espera. Com o broker indisponível, isso pode atrasar o Ctrl+C. O callback imprime falhas, mas o processo não distingue entregas confirmadas de mensagens ainda pendentes ao sair.
- Os cinco consumers usam grupos próprios e `earliest`. No Faker, a confirmação automática de offsets não depende do sucesso da transação SQL. O modo `--test` compartilha o grupo normal mesmo sem gravar no banco. A conexão e a preparação das tabelas ocorrem antes do bloco de limpeza.

## Objetivo

Permitir iniciar o consumer Faker antes do producer, encerrar ambos de forma previsível e retomar o processamento de eventos disponíveis no Kafka sem pular uma gravação pendente no PostgreSQL.

## Escopo

Aplicar e validar a solução primeiro no fluxo Faker com o cliente `confluent_kafka` existente. Preservar contratos de eventos, tabelas e o grupo `faker-consumer-group`. Adiar a aplicação aos fluxos 1–4 até avaliar o resultado.

Preservar dados, bancos, volumes, tópicos e offsets existentes. Não excluir, renomear ou migrar tópicos, redefinir offsets nem alterar a criação automática global do broker. Ficam fora GUI, Raspberry Pi, novos serviços ou dependências, Kubernetes, Schema Registry e infraestrutura de produção.

## Tarefas

- [x] Adotar `fake-data.<pacote>` em minúsculas. Usar `faker_packages.json` como referência para publicação, criação e assinatura. Manter explícito o mapeamento para tabelas e colunas SQL.
- [x] Criar um comando de preparação com `AdminClient` para executar antes dos clientes. Criar somente tópicos ausentes, aceitar criação concorrente e verificar a disponibilidade dos dez nos metadados com espera limitada. Informar falhas por tópico e sair com erro se a preparação ficar incompleta.
- [x] No producer, atender callbacks com `poll()`, limitar o tempo de entrega e reservar `flush(timeout)` para a saída. Tratar fila cheia, falhas de entrega e mensagens pendentes. Ao receber Ctrl+C, parar de gerar eventos e informar o resultado do encerramento.
- [x] No consumer, desativar o commit automático e confirmar de forma síncrona o próximo offset da partição somente após o commit SQL. Interromper o processamento em caso de falha de gravação ou confirmação. Garantir limpeza dos recursos inclusive durante a inicialização. Em `--test`, usar grupo separado sem confirmar offsets.
- [x] Adicionar testes offline e um roteiro descartável de interrupção e retomada. Documentar no README a ordem de execução, tópicos, partições, grupos, offsets, limites de espera e a diferença entre entrega ao Kafka e persistência no banco.

## Critérios de aceitação

- [x] Em Kafka descartável com criação automática desativada, preparar duas vezes resulta nos mesmos dez tópicos Faker. Uma variante preexistente com sublinhados permanece intacta e sem novas mensagens. O consumer inicia antes do producer sem `UNKNOWN_TOPIC_OR_PART` e recebe o primeiro evento.
- [x] Com o broker indisponível, a preparação falha dentro do prazo documentado. O producer sinaliza falhas ou pendências sem anunciar sucesso indevido. Como meta local, Ctrl+C encerra o producer em até cinco segundos mesmo com entrega pendente. O consumer encerra sem travar quando ocioso e libera as conexões.
- [x] Com eventos A e B na mesma partição, confirmar A e interromper antes do commit SQL de B. Reiniciar com o mesmo grupo retoma em B. Uma falha SQL em B também impede avançar além dele. Rodar `--test` não altera o offset do grupo normal nem grava no banco.
- [x] Demonstrar que uma interrupção após o commit SQL e antes da confirmação no Kafka pode repetir B. Explicar a semântica de processamento pelo menos uma vez e que `earliest` só se aplica na ausência de offset válido.
- [x] Executar as verificações com eventos sintéticos em recursos isolados, sem interferir nos serviços, dados ou grupos existentes.

## Validação

- Os 18 testes offline de contratos e confiabilidade passaram. O roteiro de retomada está no [README](../../../README.md#replay-exercise-for-a-disposable-environment).
- Em um Compose descartável com criação automática desativada, duas preparações mantiveram os dez tópicos e a variante `fake_data_person` vazia. O consumer recebeu o primeiro evento sem erro de tópico.
- Sem broker, o comando de preparação falhou em cerca de 10 segundos. O producer informou a entrega pendente e saiu cerca de 2,1 segundos após Ctrl+C. O consumer ocioso encerrou em menos de um segundo.
- A falha SQL em B, a prévia e a interrupção antes da gravação mantiveram apenas A e o offset 1. A interrupção entre commits e a retomada produziram A, B, B e offset 2. Repeti o exercício com o depurador e confirmei a mesma janela de duplicação.
