
Fix the Databricks Python script job runtime error in:

05_ml_mscs_mrt_batch_execution.py

Error:

NameError: name '__file__' is not defined

Traceback:

main() -> _load_modules() -> line 26

Current failing code:

directory = str(Path(__file__).resolve().parent)

Databricks executes this workspace Python script through
exec(compile(...)), and __file__ is unavailable.

Implement robust script directory resolution that works
both during normal Python execution and during this
Databricks Python script job execution.

Use __file__ when available.

When __file__ is unavailable, use the actual compiled
script filename available through the execution
function's code object, for example:

_load_modules.__code__.co_filename

Validate that the resolved directory contains the
expected central configuration and batch Python files.

Do not rely blindly on the current working directory
or sys.argv[0].

Do not hardcode user-specific Databricks workspace paths.

If the script directory cannot be resolved, fail with
a clear diagnostic message.

Preserve the existing importlib module-loading approach
for numeric-prefixed batch Python files.

Check the remaining batch files for any similar
unguarded __file__ references.

Add a lightweight local test simulating execution via
exec(compile(source, actual_filename, "exec"))
without defining __file__.

Do not change:

- Existing Databricks job parameters.
- Model URI.
- Source configuration.
- Output configuration.
- Read-only preflight functionality.
- Write safeguards.
- File naming.
- Directory structure.

Do not create new files or subfolders.

Make only the minimal runtime compatibility fix.

Perform local syntax validation and report the exact
changes made.
