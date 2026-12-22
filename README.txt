import psutil

memory = psutil.virtual_memory()

print("Total host RAM (MB):", memory.total // (1024 ** 2))
print("Available host RAM (MB):", memory.available // (1024 ** 2))
print("Free host RAM (MB):", memory.free // (1024 ** 2))
print("Memory utilization (%):", memory.percent)
