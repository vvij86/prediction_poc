print("TASK VALUE DIAGNOSTIC")

print("DBUtils type:", type(dbutils).__name__)

result = dbutils.jobs.taskValues.set(
    key="diagnostic_status",
    value="TEST_OK"
)

print("Return value:", repr(result))
print("Return type:", type(result).__name__)

print("DIAGNOSTIC COMPLETED")
