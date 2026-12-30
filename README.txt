from pii_framework import decrypt_table
from pyspark.sql import functions as F

SOURCE_TABLE = (
    "mer_wealth_dev.mer_wealth_normalized."
    "mscs_mrt_account_money_inflow"
)

COLUMN_NAME = "inflowSourceDescription"

print("Import successful")






decrypted_df = decrypt_table(
# Make the notebook's Spark session available
# to Sai's decryption function
decrypt_table.__globals__["spark"] = spark

decrypted_df = decrypt_table(
    source_table_name=SOURCE_TABLE,
    columns_to_decrypt=[
        COLUMN_NAME
    ],
    secret_scope="mer_dev_wealth_mscs_scope",
    secret_key_name="key_mongo_sql_pass",
    key_encoding="passphrase-sha256",
    input_format="base64",
    select_columns=[
        COLUMN_NAME
    ]
)

print("Decryption DataFrame created successfully")






display(
    decrypted_df
    .filter(F.col(COLUMN_NAME).isNotNull())
    .select(COLUMN_NAME)
    .limit(20)
)




