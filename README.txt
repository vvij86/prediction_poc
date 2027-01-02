from pathlib import Path

module_path = Path(validation_module.__file__)
source_code = module_path.read_text(encoding="utf-8")

print(
    "Updated attribute exists in file:",
    "self.contribution_only" in source_code
)

print(
    "Updated method exists in file:",
    "def contribution_setup(" in source_code
)

print(
    "Loaded attribute available:",
    hasattr(validation, "contribution_only")
)

print(
    "Loaded method available:",
    hasattr(validation, "contribution_setup")
)
