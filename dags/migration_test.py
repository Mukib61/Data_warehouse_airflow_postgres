from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import os
from psycopg2.extras import execute_values
import pandas as pd
from sqlalchemy import create_engine

@dag(dag_id='migration_test_dag')
def migration_test():
    @task.python()
    def test_migration():
        conn_source = PostgresHook(postgres_conn_id='db').get_conn()
        conn_destination = PostgresHook(postgres_conn_id='Warehouse').get_conn()
        cursor_source = conn_source.cursor()
        cursor_destination = conn_destination.cursor()

        batch = 50

        #fetch previous xmin value from log table
        cursor_destination.execute("""
                                select x_min from office_log where table_name = 'office_info'
                                """)
        last_xmin = cursor_destination.fetchone()[0]

        print(f"last_xmin:{last_xmin}")

        #fetching data from source
        cursor_source.execute("""
                            select id,
                            version,
                            account_no, 
                            adjusted_amount, 
                            adjusted_installment_amount,
                            advance_collection_amount,
                            xmin::text::bigint as xmin_value 
                            from public.loan_account 
                            where xmin::text::bigint > %s
                            limit %s""",(last_xmin,batch,))
        rows = cursor_source.fetchall()

        #storing data into dataframe
        df  = pd.DataFrame(rows)
        columns = [desc[0] for desc in cursor_source.description]
        df = pd.DataFrame(rows, columns=columns)

        print('fetching data to temp table is loading!')

        #storing data from dataframe to temp table
        data = df[['id','version','account_no', 'adjusted_amount', 'adjusted_installment_amount', 'advance_collection_amount','xmin_value']].values.tolist()
        
        temp_table_insertion_query = """insert into public.temp_loan_account_staging(id,
                            version,
                            account_no, 
                            adjusted_amount, 
                            adjusted_installment_amount,
                            advance_collection_amount,xmin_value) values %s"""
        
        execute_values(cursor_destination,temp_table_insertion_query,data)
        
        print('fetching data to temp completed!')
        #fetch temp data
        cursor_destination.execute("""select id,
                            version,
                            account_no, 
                            adjusted_amount, 
                            adjusted_installment_amount,
                            advance_collection_amount from public.temp_loan_account_staging""")
        temp = cursor_destination.fetchall()

        #loading to destination
        execute_values(cursor_destination,"""insert into loan_account_staging(id,
                            version,
                            account_no, 
                            adjusted_amount, 
                            adjusted_installment_amount,
                            advance_collection_amount) 
                            values %s on conflict(id) do update set 
                            version = excluded.version,
                            account_no = excluded.account_no,
                            adjusted_amount = excluded.adjusted_amount,
                            adjusted_installment_amount = excluded.adjusted_installment_amount,
                            advance_collection_amount = excluded.advance_collection_amount
                            """,temp)


        #fetching max xmin from previous batch
        cursor_destination.execute("select max(xmin_value) from public.temp_loan_account_staging")
        new_xmin = cursor_destination.fetchone()[0]

        print(f"new_xmin value:{new_xmin}")

        #updating the log table to continue the pipeline
        cursor_destination.execute("update office_log set x_min = %s, updated_at = current_timestamp where table_name='office_info'",(new_xmin,))

        #clearing temp table 
        cursor_destination.execute("truncate public.temp_loan_account_staging")

        conn_destination.commit()
        conn_source.commit()
        cursor_source.close()
        cursor_destination.close()
        conn_source.close()
        conn_destination.close()

    test = test_migration()
    test
migration_test()