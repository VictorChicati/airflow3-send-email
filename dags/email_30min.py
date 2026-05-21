# Desenvolvido por Victor Chicati
from datetime import datetime, timedelta, timezone
import urllib.parse
import requests

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk.bases.hook import BaseHook 
from airflow.utils.email import send_email

# Configuração dos Projetos
MONITORAMENTO_CONFIG = {
    "dag_exemplo": {
        "emails": ["responsavel@empresa.com"],
        "titulo_projeto": "Falhas na atualização do projeto 1",
    },
    
    "dag_exemplo2": {
        "emails": ["responsavel@empresa.com"],
        "titulo_projeto": "Falhas na atualização do projeto 2",
    }
}

def consultar_falhas_via_api():
    # 1. Recuperamos a conexão
    conn = BaseHook.get_connection('airflow_api')
    
    # Tratativa para garantir que a URL tenha o protocolo (http://)
    host = conn.host.strip()
    if not host.startswith('http'):
        base_url = f"http://{host}"
    else:
        base_url = host
    
    base_url = base_url.rstrip('/')
    
    # 2. Solicitação do Token (Airflow 3.0 utiliza OAuth2/FastAPI)
    try:
        auth_response = requests.post(
            f"{base_url}/auth/token",
            json={
                "username": conn.login,
                "password": conn.password
            },
            timeout=10
        )
        auth_response.raise_for_status()
        token = auth_response.json().get("access_token")
    except Exception as e:
        print(f"Erro na autenticação: {str(e)}")
        raise

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    agora = datetime.now(timezone.utc)
    limite_tempo = (agora - timedelta(minutes=30)).isoformat()

    alertas_enviados = 0

    for dag_id, config in MONITORAMENTO_CONFIG.items():
        query_params = urllib.parse.urlencode({
            "state": "failed",
            "end_date_gte": limite_tempo
        })
        
        endpoint = f"{base_url}/api/v2/dags/{dag_id}/dagRuns/~/taskInstances?{query_params}"      
          
        try:
            response = requests.get(endpoint, headers=headers, timeout=15)
            response.raise_for_status()
            
            dados = response.json()
            task_instances = dados.get("task_instances", [])

            if not task_instances:
                continue

            contagem_falhas = {}
            for ti in task_instances:
                t_id = ti["task_id"]
                contagem_falhas[t_id] = contagem_falhas.get(t_id, 0) + 1

            enviar_relatorio(dag_id, config, contagem_falhas)
            alertas_enviados += 1

        except Exception as e:
            print(f"Erro ao consultar API para a DAG {dag_id}: {str(e)}")

    return f"Concluído. {alertas_enviados} alertas enviados."

def enviar_relatorio(dag_id, config, contagem_falhas):
    corpo_email = f"""
    <h3>Relatório de Falhas no ETL - Últimos 30 minutos</h3>
    <p>A DAG <b>{dag_id}</b> apresentou falhas recentes.</p>
    <table border="1" style="border-collapse: collapse; width: 100%;">
        <tr style="background-color: #f2f2f2;">
            <th style="padding: 8px;">Task</th>
            <th style="padding: 8px;">Qtd Falhas</th>
        </tr>
    """
    for task_id, qtd in contagem_falhas.items():
        corpo_email += f"<tr><td style='padding:8px;'>{task_id}</td><td style='padding:8px;'>{qtd}</td></tr>"
    
    corpo_email += "</table><p><i>Monitoramento automático do airflow</i></p>"

    send_email(
        to=config["emails"],
        subject=config["titulo_projeto"],
        html_content=corpo_email
    )

with DAG(
    dag_id="falhas_etl_30min",
    start_date=datetime(2023, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    tags=["airflow", "falhas", "monitoramento"],
) as dag:

    tarefa_monitora = PythonOperator(
        task_id="verificar_api_e_alertar",
        python_callable=consultar_falhas_via_api
    )