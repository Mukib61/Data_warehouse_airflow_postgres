
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook  
import os

from pendulum import datetime 

@dag(dag_id="warehouse_dag")


def warehouse(): 
    @task.python()
    def Extract():
            conn = PostgresHook(postgres_conn_id='Warehouse').get_conn()
            cursor = conn.cursor()

            folder_path = "data/"
            for file in os.listdir(folder_path):
                if file.endswith(".csv"):
                    print(f"Data fetching test result: {file}")
                    table_name = file.replace(".csv", "")
                    file_path = os.path.join(folder_path, file)

                    with open(file_path, "r") as f:
                        cursor.copy_expert(
                            f"COPY bronze.{table_name} FROM STDIN WITH CSV HEADER delimiter ','",
                            f
                        )
                        print(f"Data inserted successfully for {table_name}")
            conn.commit()   
    @task.python()
    def Transform():
        conn = PostgresHook(postgres_conn_id='Warehouse').get_conn()
        cursor = conn.cursor()

        cursor.execute("CALL silver.transformation_b2s();")
        
        conn.commit()



    @task.python()
    def Load():
        conn = PostgresHook(postgres_conn_id='Warehouse').get_conn()
        cursor = conn.cursor()

        cursor.execute("CALL gold.data_mart_s2g();")
        
        conn.commit()
    extract = Extract()
    transform = Transform()
    Load = Load()
    extract >> transform >> Load
warehouse()














# @task.python()
#     def fetching_data_to_bronze():
#         conn= test_connection(options='-c search_path=sales,bronze')
#         cursor = conn.cursor()
#         list_of_files = []
#         list_of_tables = []

#         # Fetching the list of CSV files in the specified folder
#         folder_path = "dags/"
#         for file in os.listdir(folder_path):
#                 if file.endswith(".csv"):
#                     list_of_files.append(file)
#         print(f"Data fetching test result: {list_of_files}")

#         # Loop through each file and execute the query
#         for file in list_of_files:
#             table_name = file.replace('.csv', '')
#             try:
#                 # Check if any data already exists in the bronze schema
#                 cursor.execute(f"""
#                                select 1 from bronze.{table_name} limit 1;
#                                """)
#                 result = cursor.fetchone()
#                 print(f"Data fetching test result for {table_name}: {result}")

#                 # If no data exists, insert the data from the CSV file
#                 if result is None:
#                     file_path = os.path.join(folder_path, file)
#                     with open(file_path, 'r') as f:
#                         next(f)  # Skip the header row
#                         reader = csv.reader(f, delimiter=',')

#                         cursor.executemany(f"""
#                                            INSERT INTO bronze.{table_name} VALUES (%s, %s);
#                                            """, reader)
#                     conn.commit()
#                     print(f"Data inserted successfully for {table_name}")

#                 # If data already exists, fetch only the new data based on the maximum xmin value
#                 else:
#                     print(f"Data already exists for {table_name}. Fetching new data based on maximum xmin value.")
#                     # # Fetch the maximum xmin value from the existing data
#                     # cursor.execute(f"SELECT max(xmin:text:bigint) FROM bronze.{file};")
#                     # max_xmin = cursor.fetchone()[0]
                    
#                     # # Fetch the new data from the CSV file based on the maximum xmin value
#                     # cursor.execute(f"SELECT * FROM bronze.{file} WHERE xmin:text:bigint > {max_xmin};")
#                     # new_data = cursor.fetchall()

#                     # insert_query = f"INSERT INTO bronze.{file} VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) on conflict(1) do update set ("
                    
#             except Exception as e:
#                 print(f"Error executing query for {file}: {e}")