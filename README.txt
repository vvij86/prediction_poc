print("Loaded module:", validation_module.__file__)

print(
    "Contribution attribute available:",
    hasattr(validation, "contribution_only")
)

print(
    "Contribution setup available:",
    hasattr(validation, "contribution_setup")
)
