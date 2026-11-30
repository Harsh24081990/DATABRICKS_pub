# HASHICORP

HashiCorp is a company that provides tools for infrastructure automation, cloud security, and secrets management.
HashiCorp Vault, which is similar to Azure Key Vault. Both are used to securely store and manage sensitive information such as passwords, API keys, database credentials, and secrets.
Whils AKV is limited to azure cloud , Hashicorp supports Multi-cloud (Azure, AWS, GCP) and on-premises.

In Humana project, Hashicorp vault is used for saving and fetching all the secret values to connect databricks with on-premises or any other secrets. we need to provide following values in notebook:-we provide these values through config file. 
- hashicorp_url
- hashicorp_appname
- hashicorp_appfloder
- hashicorp_namespace

Along with these we give below databricks secret scop values.
- Adb_secret_scope_name
- Adb_Secret_scope_key_appid
- Adb_Secret_scope_key_secret
- Adb_Secret_scope_key_tanent_id

--------------

## Summary: 
Ex. While connecting on-premises server from databricks notebook, 
All the EDW secrete values (edw_servername, edw_database_name, edw_account_name, edw_port, edw_driver) are kept in **AKV or in the Hashicorp vault**. 
Then these values are access by the databricks at runtime via '**Databricks Secret Scope**'

---------

### onprem to databricks table load

https://github.com/Harsh24081990/DATABRICKS_pub/blob/main/oracle_to_databricks_table_load.md

------------
