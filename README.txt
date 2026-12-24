print("Available dataset variables:\n")

for name, obj in list(globals().items()):

    if name.startswith("_"):
        continue

    if any(k in name.lower() for k in [
        "train", "valid", "val_", "feature",
        "target", "dtrain", "dval", "horizon"
    ]):

        if hasattr(obj, "shape"):
            print(name, type(obj).__name__, obj.shape)

        elif hasattr(obj, "columns"):
            print(name, type(obj).__name__,
                  "Columns:", len(obj.columns))

        else:
            print(name, type(obj).__name__)
