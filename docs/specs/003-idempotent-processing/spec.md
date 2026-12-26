# SDD 003 — Idempotent Event Processing

**Concluída e validada no fluxo Faker.** O diagnóstico descreve o comportamento anterior.

## Diagnóstico

Na SDD 002, o consumer gravou B no PostgreSQL e foi interrompido antes de confirmar o offset. Ao reiniciar, releu B e gravou uma segunda linha. A chave Kafka identifica o pacote, e o `id SERIAL` identifica a linha criada em cada inserção. Nenhum dos dois identifica o evento original.

## Objetivo

Manter o processamento *at-least-once* e garantir que cada evento reconhecido pelo pipeline Faker produza uma única linha de negócio, mesmo após reentrega ou interrupção entre os dois commits.

## Escopo e decisão

- **Eventos novos.** Gerar um `event_id` com `uuid.uuid4()` uma vez por evento e preservá-lo em tentativas e republicações. Manter a chave Kafka e os campos atuais. O identificador acompanha o evento mesmo quando o offset muda.
- **Mensagens antigas.** Na ausência de `event_id`, usar tópico, partição e offset. Essa combinação identifica uma releitura do mesmo registro. Uma republicação sem ID em outro offset é um novo registro. Conteúdo igual, por si só, não indica duplicidade.
- **Persistência.** Usar uma tabela auxiliar `faker_processed_events` no banco Faker, com chave primária textual e prefixos distintos para UUID e posição Kafka. Uma única tabela atende aos dez pacotes sem alterar as tabelas atuais. A proteção começa no primeiro processamento com o novo controle. Linhas históricas sem identidade registrada permanecem intactas.
- Limitar a mudança ao Faker. Preservar tópicos, grupos, dados, tabelas e volumes existentes. Usar apenas os recursos atuais do Python, PostgreSQL e Kafka. Excluir deduplicação retroativa e mudanças nos demais pipelines.

## Tarefas

- [x] Adicionar o identificador ao producer e resolver a identidade no consumer. Validar IDs recebidos e reservar a regra legada para mensagens sem o campo.
- [x] Criar a tabela auxiliar de forma idempotente. Na mesma transação SQL, registrar a chave com `INSERT ... ON CONFLICT DO NOTHING RETURNING` e inserir os dados do pacote somente se a chave for nova.
- [x] Confirmar o próximo offset somente após o commit SQL, inclusive quando a chave já estava registrada. Em falha SQL, reverter a transação e interromper sem avançar o offset. Preservar o modo `--test` sem gravações ou confirmações.
- [x] Adicionar testes offline e repetir o exercício de interrupção da SDD 002 em Kafka e PostgreSQL descartáveis, com dados sintéticos.
- [x] Atualizar o README e o exercício de retomada. Explicar que *at-most-once* admite perda, *at-least-once* admite reentrega e idempotência evita repetir o efeito. Distinguir esse efeito único no PostgreSQL de uma garantia *exactly-once* que abranja toda a operação entre Kafka e PostgreSQL.

## Critérios de aceitação

- [x] Publicar duas vezes o mesmo evento com o mesmo ID em offsets distintos gera uma linha de negócio. Dois IDs diferentes com os mesmos dados geram duas linhas. Os dez pacotes mantêm seus mapeamentos.
- [x] Uma mensagem antiga sem ID é aceita. Reler a mesma posição Kafka não duplica a linha. Registros históricos permanecem inalterados.
- [x] Com A e B na mesma partição, interromper após o commit SQL de B e antes do commit Kafka. Reiniciar com o mesmo grupo relê B, mantém apenas A e B no banco e avança para o próximo offset.
- [x] Forçar falha após registrar a chave e antes de concluir a inserção. A transação não deixa chave nem linha parcial, o offset permanece pendente e a retomada grava o evento uma vez.
- [x] O modo `--test` não altera o banco nem os offsets do grupo normal. As verificações usam apenas recursos isolados e o README documenta as garantias e os limites para mensagens antigas.

## Validação

- Passaram 26 testes offline de contratos e confiabilidade. O [README](../../../README.md#idempotent-processing) inclui as garantias e o exercício de retomada.
- No Compose descartável, interrompi o consumer após o commit SQL de B. A retomada avançou o offset de 1 para 2 sem repetir B. Republicar B com o mesmo UUID manteve a contagem. Enviar os mesmos dados com outro UUID criou uma linha nova.
- Uma restrição SQL temporária rejeitou C. O offset permaneceu em 4 e a chave foi revertida. A prévia não alterou o estado. Após remover a causa da falha, a retomada persistiu C uma vez e confirmou o offset 5.
- A releitura de uma mensagem sem ID na mesma posição não duplicou a linha. Os dez pacotes receberam eventos repetidos sem duplicação. Uma linha histórica criada antes da tabela de controle permaneceu intacta.
