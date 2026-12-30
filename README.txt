dbutils.widgets.text("diagnostic_status", "")

received = dbutils.widgets.get("diagnostic_status")

print("Received task value:", repr(received))

if received != "TEST_OK":
    raise RuntimeError("Task-value handoff failed")

print("TASK VALUE HANDOFF: PASS")
