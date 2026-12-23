import psutil

processes = []

for p in psutil.process_iter(
    ["pid", "name", "memory_info"]
):
    try:
        info = p.info
        if info["memory_info"]:
            processes.append({
                "pid": info["pid"],
                "name": info["name"],
                "memory_mb": round(
                    info["memory_info"].rss / 1024**2, 2
                )
            })
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass

for p in sorted(
    processes,
    key=lambda x: x["memory_mb"],
    reverse=True
)[:10]:
    print(p)
