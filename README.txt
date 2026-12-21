import inspect

for line in inspect.getsource(baseline).splitlines():
    if "class_weighting" in line:
        print(line)
