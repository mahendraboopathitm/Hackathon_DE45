# DE-045 Ops console (Databricks App, Streamlit)

Deploy (needs the owner's consent):
    databricks apps create de45-ops-console --profile <p>
    databricks sync app /Workspace/Users/<me>/de45_data_contracts_app --profile <p>
    databricks apps deploy de45-ops-console --source-code-path /Workspace/Users/<me>/de45_data_contracts_app --profile <p>

Then grant the app's service principal: CAN_USE on the SQL warehouse, USE CATALOG/USE SCHEMA/SELECT on the schema,
MODIFY on `de45_quarantine_approvals` only, and CAN_RUN on the pipeline (optional, for the "run update" button).
