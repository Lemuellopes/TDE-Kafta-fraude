# TDE 03 - Detecção de Fraude com Apache Kafka

## Descrição
Projeto desenvolvido para o TDE 03 da disciplina de Sistemas Distribuídos.  
O sistema simula transações financeiras e detecta possíveis fraudes em tempo real usando Apache Kafka.

---

## Estrutura do Projeto

- producer/ → envia transações simuladas a cada 3 segundos.
- consumer/ → lê transações, detecta fraudes e salva no PostgreSQL.
- sql/ → scripts de criação de tabelas.
- docker-compose.yml → sobe os serviços (Kafka, Zookeeper, Postgres, Redis).

---

## Como Executar

### 1. Inicie os containers Docker:
```bash
docker-compose up -d
```

### 2. Ative o ambiente virtual:
```bash
source venv/Scripts/activate
```

### 3. Rode o Producer (gerador de transações):
```bash
python producer/producer.py
```

### 4. Rode o Consumer (detecção de fraude):
```bash
python consumer/consumer.py

```
### Limpar a tabela antes de rodar o consumer (importante limpar, antes de exexutar o consumer)
docker exec -it tde-kafta-postgres-1 psql -U tde -d tde_db

TRUNCATE TABLE transacoes;
\q

---

## Regras de Fraude Implementadas

- **ALTO_VALOR:** transação com valor >= 10000.  
- **TEMPO_60s:** mesmo cliente com 4 transações em menos de 60 segundos.  
- **GEO_10m:** mesmo cliente com 2 transações em cidades diferentes em até 10 minutos.

---

## Banco de Dados

Tabela: `transacoes`

| Campo        | Tipo      | Descrição                 |
| ------------ | --------- | ------------------------- |
| id_transacao | VARCHAR   | ID único da transação     |
| id_cliente   | VARCHAR   | Identificador do cliente  |
| valor        | NUMERIC   | Valor da transação        |
| country      | VARCHAR   | País                      |
| city         | VARCHAR   | Cidade                    |
| hora         | TIMESTAMP | Momento                   |
| fraude       | BOOLEAN   | Se foi detectada fraude   |
| motivos      | TEXT      | Motivos da fraude         |
| raw          | JSONB     | Dados brutos da transação |

---

## Prints e Logs
As fraudes detectadas aparecem no console do `consumer`, por exemplo:

```
     FRAUDE DETECTADA
Cliente: 28d2c536-f65c-40d5-937c-3cb0bb79e5fc
Motivos: ALTO_VALOR, TEMPO_60s
Valor: 426676.00 | Cidade: São Paulo
```

---

## Autor
Lemuel Lopes Sousa
