
# Airflow Task Failure Monitor (API-Based)

Este projeto automatiza o monitoramento e o envio de alertas por e-mail sobre falhas em Tasks no **Apache Airflow 3.0+**. Através da API REST do Airflow, a DAG consulta o estado das execuções de outras DAGs em intervalos definidos e notifica os responsáveis de forma consolidada.

## 📌 Visão Geral

Diferente do método tradicional de `on_failure_callback`, este projeto utiliza uma abordagem centralizada. Uma DAG de monitoramento dedicada consulta a API do Airflow para identificar falhas ocorridas em um intervalo de tempo (ex: últimos 30 minutos) e envia um relatório formatado em HTML.

### Principais Benefícios:
- **Centralização:** Um único lugar para gerenciar quem recebe alertas de quais DAGs.
- **Relatório Consolidado:** Agrupa múltiplas falhas de tasks em um único e-mail, evitando spam.
- **Compatibilidade:** Desenvolvido seguindo os padrões do **Airflow 3.0** (OAuth2/FastAPI e `airflow.sdk`).
- **Desacoplamento:** Não exige alteração no código das DAGs monitoradas.

## Tecnologias Utilizadas

- **Python** (Requests, Urllib)
- **Apache Airflow 3.0+**
- **Airflow REST API**
- **SMTP/Email Service**

## Pré-requisitos

1. **Airflow Connection:** É necessário criar uma conexão no Airflow com o ID `airflow_api`.
   - **Conn Type:** `Generic` ou `HTTP`.
   - **Host:** URL do seu Airflow (ex: `http://localhost:8080`).
   - **Login:** Seu usuário.
   - **Password:** Sua senha.
2. **Configuração de E-mail:** O Airflow deve estar configurado para enviar e-mails (`SMTP` configurado no `airflow.cfg`).


### Como configurar o Monitoramento
No código da DAG, localize o dicionário `MONITORAMENTO_CONFIG`. Adicione as DAGs que você deseja monitorar e os respectivos e-mails:

```python
MONITORAMENTO_CONFIG = {
    "nome_da_sua_dag_1": {
        "emails": ["responsavel@empresa.com"],
        "titulo_projeto": "Falha no Processo X",
    },
    "etl_suprimentos": {
        "emails": ["responsavel@empresa.com"],
        "titulo_projeto": "Alerta: Falhas no Almoxarifado",
    }
}
```

### Ajustar o Intervalo
Cada DAG deverá possuir um schedule diferente, alterando o trecho de código abaixo:
```python
schedule="*/30 * * * *",
# ...
limite_tempo = (agora - timedelta(minutes=30)).isoformat()
```

## 📧 Exemplo de E-mail enviado

O e-mail é enviado em formato HTML com uma tabela clara:

| Task | Qtd Falhas |
| :--- | :--- |
| extract_data_task | 1 |
| transform_data_task | 2 |

---

## 🔍 Detalhes Técnicos

- **Autenticação:** O script realiza um POST no endpoint `/auth/token` para obter um `access_token` (Padrão Airflow 3.0).
- **Consulta:** Utiliza o endpoint `/api/v2/dags/{dag_id}/dagRuns/~/taskInstances` com filtros de `state=failed` e data de término.
- **Tratamento de Erros:** Possui blocos `try-except` para garantir que falhas na API ou na rede não quebrem o fluxo de monitoramento.


---
**Desenvolvido por:** [Victor Chicati](https://github.com/victorchicati)