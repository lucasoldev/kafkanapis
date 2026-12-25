# SDD 001 — Project Stabilization and Reproducibility

**Concluída.** Todos os critérios de aceitação foram verificados. O diagnóstico abaixo descreve o estado inicial de `236d88d`.

## Objetivo

Permitir que uma pessoa reproduza o fluxo Faker → Kafka → PostgreSQL a partir de um clone limpo, sem Pi-hole ou Raspberry Pi, e consiga identificar os pré-requisitos dos outros quatro fluxos.

## Diagnóstico

- **Dependências.** O `requirements.txt` instala `psycopg` 3, mas os cinco consumers, o producer 4 e `scripts/insert_public_apis.py` importam `psycopg2`. O backend local usa `confluent_kafka` e só o producer do Raspberry usa `kafka-python`, ao contrário do README. O protótipo `tests/pyqt-test.py` também requer PyQt6 e qtawesome, ausentes da lista. Paramiko está sem versão definida.
- **PostgreSQL.** O Compose configura apenas o banco `postgres`. Faltam instruções para criar os bancos da aplicação e as tabelas `dns_logs` e `api_logs` dos consumers 1 e 2. Os consumers 3 a 5 criam suas tabelas após conectar. O producer 4 exige um catálogo preenchido. O script de carga fixa `public_apis`, ignora `DB_PUBLIC_APIS` e pode duplicar entradas em nova execução.
- **Faker (5).** O consumer lê `config.FAKER_DB` na importação, inclusive com `--test`. A chave falta em `config.py` e `.env-example`. O producer usa os nomes dos métodos de `faker_packages.json` como chaves. O consumer busca nomes de colunas diferentes, como `phone` para `phone_number` e `zipcode` para `postcode`, passando valores nulos ao SQL.
- **Pi-hole (1–3).** No fluxo 1 os dois exemplos coincidem em `pi_hole_logs_file`, mas o padrão do Raspberry e `PROJECT_COMMANDS.txt` usam `pi-hole.logs.file`. No fluxo 2 ambos usam três tópicos fixos `pi-hole.logs.api.*` e ignoram `PIHOLE_API_LOG_TOPIC`. No fluxo 3 o producer fixa cinco tópicos `pi-hole.ideas.*`, enquanto o consumer recebe `pi_hole_ideas_*` pelo exemplo. Assim nenhum dos cinco coincide. Os producers 2 e 3 também imprimem o identificador de sessão.
- **Docker Compose.** O broker anuncia `${KAFKA_HOST_IP}:9092` mesmo quando muda a porta publicada por `KAFKA_PORT`. Kafka UI, Kafdrop e AKHQ iniciam em `kafka:9092`, mas dependem de alcançar o endereço anunciado. O exemplo usa um IP fictício. Kafka e as três interfaces usam `latest`.
- **Documentação e testes.** O README inicia o Compose antes de configurar o ambiente, cita `.env.example` em vez de `.env-example`, aponta para `faker_producer` em vez de `producer_5_faker` e lista variáveis e tópicos desatualizados, inclusive `public_api_data` no fluxo 4. Com `--test`, os consumers mantêm os grupos normais e podem avançar offsets. Os producers 2–4 ainda podem acessar HTTP, SSH ou PostgreSQL.

## Escopo

Corrigir a instalação local, a configuração, os contratos entre os cinco pares e as instruções de inicialização. Preservar tópicos existentes, formatos de eventos, tabelas e interfaces. Excluir novas funcionalidades, evolução da GUI, novos serviços, migrações e intervenções no Raspberry Pi ou em recursos existentes.

## Tarefas

- [x] Alinhar o driver aos imports, verificar versões compatíveis e documentar separadamente os requisitos locais, do Raspberry e da GUI opcional.
- [x] Definir `FAKER_DB`, conciliar os tópicos com os exemplos e mapear as chaves dos dez pacotes Faker para as colunas atuais. Omitir identificadores de sessão dos logs.
- [x] Alinhar endereços anunciados e portas para host e containers, documentar o acesso opcional pela rede local e fixar versões verificadas das imagens com `latest`.
- [x] Documentar a preparação de bancos e tabelas vazios e a carga inicial do catálogo respeitando `DB_PUBLIC_APIS`. Evitar duplicação na repetição da carga.
- [x] Corrigir README e comandos, indicando diretório de execução, variáveis por fluxo, efeitos de `--test` e verificações isoladas.

## Critérios de aceitação

- [x] Em ambiente Python limpo na versão documentada, a instalação local e `pip check` passam. Os imports necessários ao backend funcionam sem a GUI.
- [x] Com os exemplos preenchidos, `docker compose config` valida. Em ambiente descartável, clientes do host e da rede Compose alcançam o broker após obter os metadados, inclusive com porta externa alternativa.
- [x] Uma comparação offline confirma os tópicos de cada par, incluindo os três de logs e os cinco de métricas. Eventos de exemplo dos dez pacotes Faker preservam os valores mapeados nos parâmetros SQL.
- [x] Seguindo apenas o README em ambiente descartável, um evento Faker chega à tabela esperada com os campos conferidos. Os pré-requisitos SQL dos demais fluxos estão documentados e repetir a carga do catálogo não duplica registros.
- [x] As verificações usam dados sintéticos e recursos isolados, sem acessar o Raspberry Pi ou alterar bancos, volumes, serviços, dados ou offsets existentes.


## Verificação

- Python 3.12 em ambiente virtual limpo. Instalação, `pip check` e os sete testes de `python -m pytest -q tests/test_contracts.py` passaram.
- Kafka 4.1.1 e PostgreSQL 15.12 temporários em loopback. Os dois listeners retornaram as portas esperadas nos metadados. Os dez pacotes chegaram às tabelas com os valores conferidos. Também foram executados os dois módulos Faker em processos separados.
- As tabelas dos fluxos 1 e 2 aceitaram inserts sintéticos. Os consumers 3 e 4 criaram suas tabelas. Duas cargas em `DB_PUBLIC_APIS=catalog_test` mantiveram 13 endpoints distintos.
- As quatro tags fixadas foram conferidas no Docker Hub. O Compose validou a configuração nas portas externas 9092 e 19092.
- Executei o roteiro do README em um projeto Compose descartável, com nomes de containers gerados pelo Compose e PostgreSQL na porta 45432 para preservar o ambiente existente. O cliente no host recebeu `localhost:9092` e depois `localhost:19092` nos metadados. Outro container listou os tópicos por `kafka:9092` nas duas execuções.
- O fluxo gravou um endereço na primeira execução e uma pessoa na segunda. Conferi nome, e-mail, telefone e celular da tabela `faker_person` com o evento completo do Kafka. Removi os containers, a rede e o volume temporários.
