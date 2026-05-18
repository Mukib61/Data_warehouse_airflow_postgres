from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook  
import os

from pendulum import datetime 
import pandas as pd

@dag(dag_id="summary")
def summary():
    @task.python
    def metadata(**kwargs):
            conn_id = PostgresHook(postgres_conn_id = "main")
            sql  = "select * from test_mukib.table_meta_data"
            rows = conn_id.get_records(sql)
            print(rows)

            ti = kwargs['ti']

            metadata_dict = {}
            for table_name, columns in rows:
                metadata_dict[table_name] = columns
            ti.xcom_push(key = 'fetched_metadata',value = metadata_dict)
            print(metadata_dict)


    @task.python
    def count(**kwargs):
         conn_id = PostgresHook(postgres_conn_id = "main")
         ti = kwargs['ti']
         fetched_metadata = ti.xcom_pull(task_ids='metadata',key= 'fetched_metadata')
         print(fetched_metadata)

         for table_name, columns in fetched_metadata.items():
            ctes = []
            select_columns = []
            join_clauses = []

            for idx, column_name in enumerate(columns):

                alias = f"t{idx}"

                ctes.append(f"""
                {alias} as (
                    select
                        date({column_name}) as trx_date,
                        count(*) as {column_name}_count
                    from {table_name}
                    	where office_info_id in (391)
                        and date_created >= '2025-01-01'
                        and date_created < '2025-03-01'
                    group by 1
                )
                """)

                select_columns.append(
                    f"{alias}.{column_name}_count"
                )

                if idx > 0:
                    join_clauses.append(f"""
                    inner join {alias}
                        on t0.trx_date = {alias}.trx_date
                    """)

            final_sql = f"""
            with
            {",".join(ctes)}

            select
                t0.trx_date,
                {select_columns[0]}

            from t0

            {' '.join(join_clauses)}

            order by 2
            """

            print(final_sql)

            count = conn_id.get_records(final_sql)
            
            df = pd.DataFrame.from_dict(count)   
            print(df) 
         
    metadata = metadata()
    count = count()
    metadata >> count
summary()