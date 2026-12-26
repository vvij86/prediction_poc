import sys
import runpy

original_argv = sys.argv.copy()

try:
    sys.argv = [
        str(script_path),
        "--help"
    ]

    runpy.run_path(
        str(script_path),
        run_name="__main__"
    )

except SystemExit as e:
    if e.code not in (0, None):
        raise

finally:
    sys.argv = original_argv
