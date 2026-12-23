import os
import psutil

MB = 1024 ** 2

memory = psutil.virtual_memory()

print("Total memory (MB):", memory.total // MB)
print("Available memory (MB):", memory.available // MB)
print("Python process memory (MB):",
      psutil.Process(os.getpid()).memory_info().rss // MB)

for path in [
    "/sys/fs/cgroup/memory.stat",
    "/sys/fs/cgroup/memory/memory.stat"
]:
    if os.path.exists(path):
        print("\nContainer memory breakdown:")
        print(open(path).read())
        break
