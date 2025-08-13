import asyncpg
import os

async def get_connection():
    return await asyncpg.connect(
        user=os.environ.get("POSTGRES_USER"),
        password=os.environ.get("POSTGRES_PASSWORD"),
        database=os.environ.get("POSTGRES_DB"),
        host=os.environ.get("POSTGRES_HOST"),
        port=os.environ.get("POSTGRES_PORT")
    )


async def start_database(logger):
    logger.info("Dropando dimensões se já existirem")
    drop_query = 'DROP TABLE IF EXISTS dim_fuel, dim_region, dim_flag, dim_uf, dim_city, measurment'

    queries_array = [
        "CREATE TABLE IF NOT EXISTS dim_fuel (id_fuel SERIAL PRIMARY KEY, fuel_name VARCHAR)",
        "CREATE TABLE IF NOT EXISTS dim_region (id_region SERIAL PRIMARY KEY, region_name varchar)",
        "CREATE TABLE IF NOT EXISTS dim_flag (id_flag SERIAL PRIMARY KEY, flag_type varchar)",
        "CREATE TABLE IF NOT EXISTS dim_uf (id_uf SERIAL PRIMARY KEY, uf_name varchar)",
        "CREATE TABLE IF NOT EXISTS dim_city (id_city SERIAL PRIMARY KEY, city_name varchar)",
        """
        CREATE TABLE IF NOT EXISTS measurment (
            id SERIAL PRIMARY KEY,
            price NUMERIC,
            measurement_date DATE,
            gas_station_name varchar,
            cnpj_gas_station varchar,
            fuel_type_id INTEGER,
            uf_id INTEGER,
            city_id INTEGER,
            region_id INTEGER,
            FOREIGN KEY(fuel_type_id) REFERENCES dim_fuel(id_fuel),
            FOREIGN KEY(uf_id) REFERENCES dim_uf(id_uf),
            FOREIGN KEY(city_id) REFERENCES dim_city(id_city),
            FOREIGN KEY(region_id) REFERENCES dim_region(id_region)
        )
        """
    ]

    regions = ["'SE'", "'NE'", "'CO'", "'N'", "'S'"]
    queries_array += [f"INSERT INTO dim_region(region_name) VALUES ({region});" for region in regions]

    uf_list = [
        "'AC'", "'AL'", "'AP'", "'AM'", "'BA'", "'CE'", "'DF'", "'ES'", "'GO'", "'MA'",
        "'MT'", "'MS'", "'MG'", "'PA'", "'PB'", "'PR'", "'PE'", "'PI'", "'RJ'", "'RN'",
        "'RS'", "'RO'", "'RR'", "'SC'", "'SP'", "'SE'", "'TO'"
    ]
    queries_array += [f"INSERT INTO dim_uf(uf_name) VALUES ({uf});" for uf in uf_list]

    fuel_list = ["'GASOLINA'", "'ETANOL'", "'DIESEL'", "'GNV'"]
    queries_array += [f"INSERT INTO dim_fuel(fuel_name) VALUES ({fuel});" for fuel in fuel_list]

    try:
        conn = await get_connection()
        await conn.execute(drop_query)

        for query in queries_array:
            await conn.execute(query)

        logger.info("Dimensões criadas com sucesso")
        await conn.close()
    except Exception as error:
        logger.error(f"Erro ao criar dimensões - {error}")
