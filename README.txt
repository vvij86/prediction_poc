Review all Python files starting with "ml_mscs_" in the repository.

Identify whether any of these Python files directly or indirectly depend on external ".sql" files, configuration files or other non-Python files at runtime.

Check file-reading operations, Path.read_text(), open(), SQL script loaders, relative file paths and imported utility functions.

Provide a concise table containing:

- Python filename
- Required external file
- Purpose of the dependency
- Whether the external file is mandatory for runtime execution

Distinguish mandatory runtime dependencies from standalone SQL validation scripts.

I am planning to commit only the Python source files. Confirm whether any additional files must be committed for successful execution in Databricks.

Perform read-only analysis. Do not modify any files, install dependencies or execute training.
