I have cross-checked the feature engineering code. Out of the 8 attributes, we use only two:

- dateOfBirth – to derive member age.
- inflowSourceDescription – for contribution exclusion business rules.

Neither is stored as a raw value in the ML feature or ground truth datasets.

The remaining six attributes are not used in the current ML pipeline and can be excluded from the ML perspective, subject to confirming the rolloverCode source mapping.
