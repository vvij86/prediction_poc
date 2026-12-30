from pathlib import Path
from packaging.utils import parse_wheel_filename
from collections import defaultdict

dependency_dir = Path("/tmp/serving_full_dependency_test")

packages = defaultdict(set)

for wheel in dependency_dir.glob("*.whl"):
    name, ver, _, _ = parse_wheel_filename(wheel.name)
    packages[name].add(str(ver))

print("Total downloaded wheels:", len(list(dependency_dir.glob("*.whl"))))
print("Total unique packages:", len(packages))

print("\nDownloaded dependency versions:")
print("-" * 60)

for name, versions in sorted(packages.items()):
    print(f"{name:35} : {', '.join(sorted(versions))}")

duplicates = {
    name: versions
    for name, versions in packages.items()
    if len(versions) > 1
}

print("\nMultiple versions found:", duplicates or "None")
