from airflow.decorators import dag as dag_decorator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.python import PythonOperator
import datetime
import os
import sys
from asyncio import run
import pandas as pd


BASE_DIR = "/opt/airflow"
LOG_PATH = os.path.join(BASE_DIR, "logs", "log_scraping.log")
from loguru import logger
logger.add(LOG_PATH, rotation="1 MB", encoding="utf-8", format="{time} {level} {message}")

if BASE_DIR not in sys.path:
    sys.path.append(BASE_DIR)
from helpers.database import get_connection, start_database


async def load_dim_flag(dataframe):
    logger.info("carregando flags")
    conn = await get_connection()  # lembrar do await!
    try:
        df_flags = dataframe['Bandeira'].dropna().unique().astype(object).tolist()
        if not df_flags:
            logger.error("Nenhuma bandeira no dataset")
            return  # nada para fazer

        placeholders = ','.join(f"${i+1}" for i in range(len(df_flags)))
        query = f"SELECT flag_type FROM public.dim_flag WHERE flag_type IN ({placeholders})"
        rows = await conn.fetch(query, *df_flags)
        flags_in_db = [row['flag_type'] for row in rows]

        flags_to_insert = [f for f in df_flags if f not in flags_in_db]

        async with conn.transaction():
            for flag in flags_to_insert:
                await conn.execute("INSERT INTO dim_flag(flag_type) VALUES ($1)", flag)
        logger.success("Flags carregadas")
        
    except Exception as e:
        logger.error(e)

    finally:
        await conn.close()

async def load_dim_city(dataframe):
    logger.info("carregando city")
    conn = await get_connection()
    try:
        df_cities = dataframe['Municipio'].dropna().unique().astype(object).tolist()
        if not df_cities:
            logger.error("Nenhuma cidade no dataset")
            return
        placeholders = ','.join(f"${i+1}" for i in range(len(df_cities)))
        query = f"SELECT city_name FROM public.dim_city WHERE city_name IN ({placeholders})"
        rows = await conn.fetch(query, *df_cities)
        cities_in_db = [row['city_name'] for row in rows]
        cities_to_insert = [c for c in df_cities if c not in cities_in_db]
        async with conn.transaction():
            for city in cities_to_insert:
                await conn.execute("INSERT INTO dim_city(city_name) VALUES ($1)", city)
        logger.success("Cidades carregadas")
        
    except Exception as e:
        logger.error(e)

    finally:
        await conn.close()

    
def format_date_safe(date_str):
    from datetime import datetime
    if pd.isna(date_str):
        return None
    try:
        dt = datetime.strptime(date_str.strip(), "%d/%m/%Y")
        return dt.date()  # retorna datetime.date, não string
    except Exception as e:
        logger.error(f"Data inválida encontrada: {date_str} - {e}")
        return None
async def replace_by_id(conn, dataframe, dim, field_name) -> None:
    rows = await conn.fetch(f"SELECT * FROM public.{dim}")
    dim_map = {value: key for key, value in rows}
    dataframe[field_name] = dataframe[field_name].replace(dim_map)

async def load_measurment(dataframe):
    logger.info("Carregando dados em measurment")
    dim_to_replace = {
        "dim_city": "Municipio",
        "dim_fuel": "Produto",
        "dim_region": "Regiao - Sigla",
        "dim_flag": "Bandeira",
        "dim_uf": "Estado - Sigla"
    }

    conn = await get_connection()
    try:
        for dim, field in dim_to_replace.items():
            await replace_by_id(conn, dataframe, dim, field)
        columns_to_rename = {
            "Regiao - Sigla":"region_id",
            "Estado - Sigla":"uf_id",
            "Municipio":"city_id",
            "Revenda":"gas_station_name",
            "CNPJ da Revenda":"cnpj_gas_station",
            "Produto":"fuel_type_id",
            "Valor de Venda":"price",
            "Data da Coleta":"measurement_date"
        }
        dataframe = dataframe.rename(columns=columns_to_rename)
        logger.info("Inserindo dados no banco")
        dataframe['measurement_date'] = dataframe['measurement_date'].apply(format_date_safe)
        query_insert = """
            INSERT INTO measurment(
                price, measurement_date, gas_station_name, cnpj_gas_station,
                fuel_type_id, uf_id, city_id, region_id
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
        """
        data_to_insert = dataframe[
            ['price', 'measurement_date', 'gas_station_name', 'cnpj_gas_station',
             'fuel_type_id', 'uf_id', 'city_id', 'region_id']
        ].values.tolist()
        
        await conn.executemany(query_insert, data_to_insert)
        logger.success("Dados inseridos")
    except Exception as e:
        logger.error(f"Erro ao carregar dimensões: {e}")
    finally:
        await conn.close()

def load_dim():
    logger.info("Iniciando banco de dados")
    data_dir = os.path.join(BASE_DIR, "data")
    run(start_database(logger=logger))

    logger.info("Carregando dimensões")
    columns_to_remove = ["Numero Rua","Nome da Rua","Complemento","Bairro","Cep","Valor de Compra","Unidade de Medida"]
    years = [int(year) for year in os.listdir(data_dir)]
    try:
        for year in years:
            logger.info(f"Usando dados do ano: {year}")  
            num_semester = len(list(filter(lambda filename: filename.lower().endswith(".csv"),os.listdir(os.path.join(data_dir, str(year))))))
            for semester in range(1,num_semester+1):
                logger.info(f"{year}/{semester}")
                chunks = pd.read_csv(f"{data_dir}/{year}/preco_combustivel_{year}_{semester}.csv", chunksize=10000, delimiter=";",encoding='ISO-8859-1')
                chunks = map(lambda chunk: chunk.drop(columns_to_remove, axis=1), chunks)
                cleaned_df = pd.concat(list(chunks))
                cleaned_df = cleaned_df.dropna()
                cleaned_df = cleaned_df[cleaned_df["Produto"].isin(["GASOLINA","ETANOL","DIESEL", "GNV"])]
                cleaned_df.columns = cleaned_df.columns.str.replace('ï»¿', '')
                cleaned_df["Valor de Venda"] = cleaned_df["Valor de Venda"].str.replace(',','.').astype(float)
                run(load_dim_flag(cleaned_df))
                run(load_dim_city(cleaned_df))
                run(load_measurment(cleaned_df))
                logger.info(f"Fim do semestre {semester} do ano {year}")
    except Exception as e:
        logger.error(e)
    logger.info("Dados carregados ao banco")


@dag_decorator(start_date=datetime.datetime(2021, 1, 1), schedule="@hourly", catchup=False)
def load_data():
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")
    wait_for_get_data = ExternalTaskSensor(
        task_id="wait_for_get_data",
        external_dag_id="get_data",           # nome da DAG 1
        external_task_id="unzip_data",        # task da DAG 1 que deve ter finalizado
        mode="reschedule",                    # modo eficiente, não bloqueia worker
        poke_interval=10,                     # verifica a cada 60s
    )

    t1 = PythonOperator(task_id="load_dim", python_callable=load_dim)
    start >> wait_for_get_data >> t1 >> end
dag = load_data()