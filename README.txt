You can add the following comment to ADO Bug #3085738 and assign it back to QA.

Root Cause:

* The `accountEngagementWeb` table is empty due to the lack of matching member records in the source table `mercerdm.pin.requestsAll` in lower environments.

* Scheduled data refresh jobs do not run regularly in DEV/UAT, and manually loaded data may be overwritten by subsequent refreshes.

Workaround and Current Status:

* Jasna provided approximately 100,000 sample records, which were loaded into a temporary table in DEV.

* This data is currently being used for ML feature development, and feature dataset generation has been completed successfully.

* A separate ADO task has been created to load the required data in UAT.

* The manually loaded sample data may not align with the MercerEdge UAT source data.

Assigning the bug back to QA for review and validation.

Note: This is a workaround, not a permanent source data fix.
