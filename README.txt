Hi Sai, I received access to the Normalized schema and compared the row counts with the Landing schema. Out of 9 source tables, 7 have significant differences in record counts.

Could you please confirm whether these differences are expected due to data cleansing, deduplication or any business filtering applied in the Normalized layer?

Since our existing ML model was trained using Landing data, I wanted to clarify this before switching the automated feature engineering and batch scoring pipeline to the Normalized schema.
