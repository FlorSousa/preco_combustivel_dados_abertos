from airflow.decorators import dag as dag_decorator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
import requests
import datetime
import sys
import os
import zipfile
from loguru import logger
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import time
# Define o caminho base dentro do container
BASE_DIR = "/opt/airflow"
LOG_PATH = os.path.join(BASE_DIR, "logs", "log_scraping.log")
if BASE_DIR not in sys.path:
    sys.path.append(BASE_DIR)

logger.add(LOG_PATH, rotation="1 MB", encoding="utf-8", format="{time} {level} {message}")

def get_url(year, current_year):
    if year >=2022:
        return (f"https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/ca/precos-semestrais-ca.zip" if year == 2022 else f"https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/ca/ca-{year}-01.zip",
                f"https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/ca/ca-{year}-02.zip" if year != current_year else None)
    
    
    return (f"https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/ca/ca-{year}-01.csv",
            f"https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/shpc/dsas/ca/ca-{year}-02.csv" if year != current_year else None)


def get_session_with_retries(total_retries=5, backoff_factor=2):
    session = requests.Session()
    retry = Retry(
        total=total_retries,              # número total de tentativas
        read=total_retries,
        connect=total_retries,
        backoff_factor=backoff_factor,    # tempo de espera exponencial entre tentativas
        status_forcelist=[500, 502, 503, 504],  # erros que disparam retry
        allowed_methods=["GET"]
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session

def save_data(urls_tuple, data_dir,year):
    try:
        max_attemption = 10
        semester = 1
        session = get_session_with_retries()
        for url in urls_tuple:
            attempt = 1
            filename = f"{data_dir}/preco_combustivel_{year}_{semester}.zip" if year >= 2022 else f"{data_dir}/preco_combustivel_{year}_{semester}.csv"
            if os.path.exists(filename):
                logger.info(f"Já existe o arquivo referente a {year} semestre: {semester }")
                continue
            
            logger.info(f"Baixando dados {year} semestre: {semester}")
            if url is None:
                logger.error(f"Sem dados para o semestre : {semester} de {year}")
                continue
            while attempt <= max_attemption:
                try:
                    with session.get(url, stream=True, timeout=300) as r:
                        if not r.ok:
                            logger.error(f"Erro ao baixar dados do ano : {year} semestre: {semester}")
                            continue
                    
                        with open(filename, "wb") as file:
                            for chunk in r.iter_content(chunk_size=8192):
                                if chunk:
                                    file.write(chunk)

                    file_size = os.path.getsize(filename)
                    logger.success(f"Dados baixados com sucesso ({file_size/1024:.2f} KB) - ano: {year} semestre: {semester}")
                    break
                except Exception as e:
                    logger.error(f"Erro ao processar {year} semestre: {semester} - {e}")
                    attempt+=1
                    if attempt > max_attemption:
                        logger.error(f"Após {max_attemption} tentativas não foi possivel realizar o download {year} semestre: {semester} - {e}")
                        if os.path.exists(filename):  # Remove arquivo parcial
                            os.remove(filename)
                            break
                    time.sleep(5)
                    logger.info(f"Tentando novamente baixar os dados de {year} semestre: {semester} após 5segundos")
            semester+=1

    except Exception as e:
        logger.error(f"Erro inesperado: {e}")


def unzip_csv():
    data_dir = os.path.join(BASE_DIR, "data")
    with os.scandir(data_dir) as itens:
        dirname_list = [item.name for item in itens if item.is_dir()]
    
    for year_dir in dirname_list:
        out_dir = os.path.join(data_dir, year_dir)
        files = list(filter(lambda filename: filename.lower().endswith(".zip"),os.listdir(out_dir)))
        for file in files:
            zip_path = os.path.join(out_dir, file)
            try:
                with zipfile.ZipFile(zip_path, "r") as zip_ref:
                    csv_files = [f for f in zip_ref.namelist() if f.lower().endswith(".csv")]
                    if not csv_files:
                        logger.error("")
                        continue
                    csv_file_founded = csv_files[0]
                    output_csv_path = os.path.join(out_dir, os.path.splitext(file)[0] + ".csv")
                    with zip_ref.open(csv_file_founded) as source, open(output_csv_path, "wb") as target:
                        target.write(source.read())
                logger.success(f"Extração concluída: {file}")
            except zipfile.BadZipFile:
                logger.error(f"Arquivo ZIP corrompido: {file}")

def make_folders(years_list):
    for year in years_list:
        os.makedirs(os.path.join(BASE_DIR, "data", str(year)), exist_ok=True)
        
        
def download_data():
    logger.info("Iniciando proceso de extração")
    date = datetime.date.today()
    current_month = date.month
    current_year = date.year
    years_list = list(range(2004,current_year+1)) if current_month>6 else list(range(2004,current_year))
    make_folders(years_list=years_list)
    
    for year in years_list:
        data_dir = os.path.join(BASE_DIR, "data", str(year))
        urls_tuple = get_url(year,current_year)
        save_data(urls_tuple, data_dir, year)
    logger.info("Fim do processo de extração")

@dag_decorator(start_date=datetime.datetime(2021, 1, 1), schedule="@hourly", catchup=False)
def get_data():
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")
    t1 = PythonOperator(task_id="download_data", python_callable=download_data)
    t2 = PythonOperator(task_id="unzip_data", python_callable=unzip_csv)
    start >> t1 >> t2 >> end
dag = get_data()