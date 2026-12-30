import importlib

# Initialize Databricks runtime objects
for module_name in [
    "pii_framework.pii_decryption",
    "pii_framework.pii_get_encryption_key"
]:
    module = importlib.import_module(module_name)
    module.spark = spark
    module.dbutils = dbutils

# Execute decryption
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
